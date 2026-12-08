"""Manages tasks performed by NightShift application."""

import io
import logging
from collections.abc import Callable, Iterator
from datetime import UTC, datetime
from functools import cached_property
from pathlib import Path

from nightshift.comms.sierra_search_platform import BplSolr, NypPlatform, SearchResponse
from nightshift.comms.storage import Drive, get_credentials
from nightshift.comms.worldcat import BriefBibResponse, Worldcat
from nightshift.datastore import (
    DatabaseProvider,
    ResCatById,
    ResCatByName,
    Resource,
    WorldcatQuery,
)
from nightshift.datastore_transactions import (
    add_event,
    add_output_file,
    add_resource,
    add_source_file,
    delete_resources,
    retrieve_expired_resources,
    retrieve_new_resources,
    retrieve_open_matched_resources_with_full_bib,
    retrieve_open_matched_resources_without_full_bib,
    retrieve_open_older_resources,
    retrieve_processed_files,
    retrieve_rotten_apples,
    set_resources_to_expired,
    update_resource,
)
from nightshift.marc.marc_parser import BibReader
from nightshift.marc.marc_writer import BibEnhancer

logger = logging.getLogger("nightshift")

SIERRA_SESSION_CALLABLES: dict[str, Callable[..., BplSolr | NypPlatform]] = {
    "NYP": NypPlatform,
    "BPL": BplSolr,
}


class Tasks:
    """Handle multiple tasks completed during NightShift processing.

    Includes operations related to ingesting new files, searching Worldcat,
    manipulating results and outputting the results to a file on the SFTP drive.
    """

    def __init__(
        self,
        db_provider: DatabaseProvider,
        library: str,
        libraryId: int,
        resource_categories: dict[str, ResCatByName],
    ) -> None:
        """Initialize a `Tasks` instance.

        Args:
            db_provider: `DatabaseProvider` instance
            library: 'NYP' or 'BPL'
            libraryId: `datastore.Library.nid`
            resource_categories: dictionary by category name with associated data.

        """
        self.db_provider = db_provider
        self.library = library
        self.libraryId = libraryId
        self.res_cat = resource_categories
        try:
            self.sierra_platform_factory = SIERRA_SESSION_CALLABLES[self.library]
        except KeyError as exc:
            logger.error(
                f"Invalid library argument passed: '{self.library}'. "
                f"Must be 'NYP' or 'BPL'."
            )
            raise ValueError(
                "Invalid library argument. Must be 'NYP' or 'BPL'"
            ) from exc

    @cached_property
    def res_cat_idx(self) -> dict[int, ResCatById]:
        """A dictionary of resource categories by their id."""
        return {
            data.nid: ResCatById(
                name,
                data.sierraBibFormatBpl,
                data.sierraBibFormatNyp,
                data.srcTags2Keep,
                data.dstTags2Delete,
                data.queryDays,
            )
            for name, data in self.res_cat.items()
        }

    @cached_property
    def rotten_apples(self) -> dict[int, list[str]]:
        """Dict of org codes whose records to exclude from WorldCat results."""
        with self.db_provider.session_scope() as session:
            return retrieve_rotten_apples(session)

    def _add_brief_bib_result_to_db(
        self, resource: Resource, response: BriefBibResponse
    ) -> None:
        """Persist a single WorldCat brief bib search result."""
        updates = {"oclcMatchNumber": response.oclc_number} if response.is_match else {}
        status = "worldcat_hit" if response.is_match else "worldcat_miss"

        with self.db_provider.session_scope() as session:
            instance = update_resource(
                session, resource.sierraId, resource.libraryId, **updates
            )
            instance.queries.append(
                WorldcatQuery(
                    resourceId=resource.nid,
                    match=response.is_match,
                    response=response.as_json,
                )
            )
            add_event(session, resource, status=status)

    def _add_file_and_resources_to_db(
        self, handle: str, marc_target: io.BytesIO
    ) -> None:
        """Fetch, parse, and persist a single MARC file from SFTP to db."""
        marc_reader = BibReader(marc_target, self.library, self.libraryId, self.res_cat)

        with self.db_provider.session_scope() as session:
            file_record = add_source_file(session, self.libraryId, handle)
            logger.debug(f"Added SourceFile record for '{handle}': {file_record}")

            count = 0
            for count, resource in enumerate(marc_reader, start=1):
                resource.sourceId = file_record.nid
                add_resource(session, resource)

            logger.info(f"Ingested {count} records from the file '{handle}")

    def _add_full_bib_result_to_db(self, resource: Resource, response: bytes) -> None:
        """Persist a single WorldCat full bib record to the db."""
        with self.db_provider.session_scope() as session:
            update_resource(
                session, resource.sierraId, resource.libraryId, fullBib=response
            )

    def _add_sierra_status_to_db(
        self, resource: Resource, response: SearchResponse
    ) -> None:
        """Update status of records in DB based on Sierra status/suppression."""
        with self.db_provider.session_scope() as session:
            update_resource(
                session,
                resource.sierraId,
                resource.libraryId,
                suppressed=response.is_suppressed,
                status=response.status,
            )
            if response.status in ("staff_enhanced", "staff_deleted"):
                add_event(session, resource, response.status)

    def _check_resources_sierra_state(
        self, resources: list[Resource]
    ) -> list[tuple[Resource, SearchResponse]]:
        """Query Sierra for given resources and return status."""
        logger.info(
            f"Checking {self.library} Sierra status for {len(resources)} resources."
        )
        out = []

        with self.sierra_platform_factory() as sierra_platform:
            for resource in resources:
                response = sierra_platform.get_sierra_bib(resource.sierraId)
                out.append((resource, response))
        return out

    def _enhance_and_output_bibs(
        self, resource_category: str, resources: list[Resource]
    ) -> None:
        """Review WorldCat results and update records in DB with resulting MARC records.

        Manipulates downloaded WorldCat records, serializes them into MARC21 format,
        transfers file to SFTP, and updates database records.

        Args:
            resource_category:              name of resource category being
                                            processed
            resources:                      list of `nightshift.datastore.Resource`
                                            instances to be processed

        """
        temp_file, enhanced_resources, skipped = self._manipulate_and_serialize_bibs(
            resource_category, resources
        )
        if temp_file:
            remote_file = self._transfer_to_drive(resource_category, temp_file)
            self._update_status_enhanced_records(remote_file, enhanced_resources)
        self._update_status_skipped_records(skipped)

    def _enhance_single_bib(self, resource: Resource, out_fh: str) -> bool:
        """Enhance a single resource and write to file, or reset match on failure."""
        logger.info(f"Enhancing {self.library} Sierra bib # b{resource.sierraId}a.")
        be = BibEnhancer(resource, self.library, self.res_cat_idx)
        be.manipulate()

        if be.is_acceptable():
            be.save2file(out_fh)
            logger.debug(
                f"{self.library} b{resource.sierraId}a has been output to '{out_fh}'."
            )
            return True

        logger.warning(
            f"{self.library} b{resource.sierraId}a enhancement incomplete. Skipping."
        )
        return False

    def _get_worldcat_brief_bib_matches(
        self, resources: list[Resource]
    ) -> list[tuple[Resource, BriefBibResponse]]:
        """Query Worldcat for given resources and return results.

        Args:
            resources:
                list of `nightshift.datastore.Resource` instances

        """
        logger.info(
            f"Searching Worldcat for brief records for {len(resources)} resources."
        )

        out = []
        with Worldcat(self.library) as worldcat:
            results = worldcat.get_brief_bibs(
                resources, rotten_apples=self.rotten_apples
            )
            for resource, response in results:
                out.append((resource, response))
        return out

    def _get_worldcat_full_bibs(
        self, resources: list[Resource]
    ) -> list[tuple[Resource, bytes]]:
        """Retrieve full bib records from MetadataAPI and save responses to the db."""
        logger.info(
            f"Downloading full records from WorldCat for {len(resources)} resources."
        )
        out = []
        with Worldcat(self.library) as worldcat:
            results = worldcat.get_full_bibs(resources)
            for resource, response in results:
                out.append((resource, response))
        return out

    def _isolate_unprocessed_files(
        self, remote_files: list[str], proc_files: list[str]
    ) -> list[str]:
        """Compare unprocessed files on SFTP drive to processed files in db."""
        library_remote_files = [
            file for file in remote_files if self.library in file and "-pout" in file
        ]
        logger.debug(
            f"Found following remote files for {self.library}: {library_remote_files}."
        )

        return [f for f in library_remote_files if f not in proc_files]

    def _iter_older_resources(self) -> Iterator[tuple[str, list[Resource]]]:
        """Yield (category_name, resources) for each category and query window."""
        for res_category, res_cat_data in self.res_cat.items():
            for age_min, age_max in res_cat_data.queryDays:
                with self.db_provider.session_scope() as session:
                    resources = retrieve_open_older_resources(
                        session, self.libraryId, res_cat_data.nid, age_min, age_max
                    )
                if resources:
                    yield res_category, resources

    def _manipulate_and_serialize_bibs(
        self,
        resource_category: str,
        resources: list[Resource],
        out_fh: str = "temp.mrc",
    ) -> tuple[str | None, list[Resource], list[Resource]]:
        """Merge Sierra records with WorldCat records and serialize them to MARC.

        Args:
            resource_category:              name of resource category ('ebook', etc.)
            resources:                      list of `nightshift.datastore.Resource`
                                            instances
            out_fh:                         path of the file where records are saved

        Returns:
            tuple (output file, list of enhanced resources, list of skipped resources)

        """
        Path(out_fh).unlink(missing_ok=True)

        enhanced = []
        skipped = []
        for bib in resources:
            if self._enhance_single_bib(bib, out_fh):
                enhanced.append(bib)
            else:
                skipped.append(bib)

        logger.info(
            f"Enhanced and serialized {len(enhanced)} and skipped "
            f"{len(skipped)} {self.library} {resource_category} record(s)."
        )

        if len(enhanced) > 0:
            return (out_fh, enhanced, skipped)
        return (None, enhanced, skipped)

    def _transfer_to_drive(self, resource_category: str, src_file: str) -> str:
        """Transfer local temporary MARC21 file to network drive.

        The `library` and `resource_category` args are used for the file name on the
        network drive. After successful transfer the temporary file is deleted.

        Args:
            resource_category:             name of resource category being processed
            src_file:                      temporary local file to be transferred

        Returns:
            SFTP file handle

        Raises:
            DriveError

        """
        today = datetime.now().date()
        remote_file_name_base = f"{today:%y%m%d}-{self.library}-{resource_category}"

        creds = get_credentials()
        with Drive(*creds) as drive:
            return drive.output_file(src_file, remote_file_name_base)

    def _update_status_enhanced_records(
        self, out_file_handle: str, resources: list[Resource]
    ) -> None:
        """Upgrade status to "bot_enhanced" for given resources and record file id.

        Adds appropriate event record to the database.

        Args:
            out_file_handle:                handle of the output file
            resources:                      list of `nightshift.datastore.Resource`
                                            instances

        """
        logger.info(f"Updating {len(resources)} resources status to 'bot_enhanced'.")

        with self.db_provider.session_scope() as session:
            out_file_record = add_output_file(session, self.libraryId, out_file_handle)

            for resource in resources:
                update_resource(
                    session,
                    resource.sierraId,
                    resource.libraryId,
                    status="bot_enhanced",
                    outputId=out_file_record.nid,
                    enhanceTimestamp=datetime.now(UTC),
                )
                add_event(session, resource, status="bot_enhanced")

    def _update_status_skipped_records(self, skipped_resources: list[Resource]) -> None:
        """Upgrade status and remove full bib for skipped records."""
        with self.db_provider.session_scope() as session:
            for resource in skipped_resources:
                update_resource(
                    session,
                    resource.sierraId,
                    resource.libraryId,
                    oclcMatchNumber=None,
                    fullBib=None,
                )

    def all_resources_download_full_bibs(self) -> None:
        """Perform download of full records for matched resources."""
        with self.db_provider.session_scope() as session:
            resources = retrieve_open_matched_resources_without_full_bib(
                session, self.libraryId
            )
        if resources:
            matches = self._get_worldcat_full_bibs(resources)
            for resource, response in matches:
                self._add_full_bib_result_to_db(resource, response)
            logger.info(
                f"Downloading {len(resources)} {self.library} "
                "full records from WorldCat completed."
            )

    def all_resources_export_enhanced_bibs(self) -> None:
        """Serialize as MARC21 and output to a file of enhanced bibs."""
        for res_category, res_cat_data in self.res_cat.items():
            with self.db_provider.session_scope() as session:
                resources = retrieve_open_matched_resources_with_full_bib(
                    session, self.libraryId, res_cat_data.nid
                )
            # manipulate Worldcat bibs, serialize to MARC21 and save to SFTP
            if resources:
                self._enhance_and_output_bibs(res_category, resources)
                logger.info(
                    f"Enhancement and serialization of {self.library} {res_category} "
                    "complete."
                )

    def new_resources_add_to_db(self) -> None:
        """Import resources from newly added SFTP files to the database."""
        drive_creds = get_credentials()
        with self.db_provider.session_scope() as session:
            proc_files = retrieve_processed_files(session, self.libraryId)
        with Drive(*drive_creds) as drive:
            drive_files = drive.list_src_directory()
            unproc_files = self._isolate_unprocessed_files(drive_files, proc_files)
            logger.info(f"Found following unprocessed files: {unproc_files}.")

            for handle in unproc_files:
                marc_target = drive.fetch_file(handle)
                self._add_file_and_resources_to_db(handle, marc_target)
        logger.info(f"New {self.library} remote files have been ingested.")

    def new_resources_check_worldcat(self) -> None:
        """Search newly added resources."""
        with self.db_provider.session_scope() as session:
            resources = retrieve_new_resources(session, self.libraryId)

        if resources:
            matches = self._get_worldcat_brief_bib_matches(resources)
            for resource, response in matches:
                self._add_brief_bib_result_to_db(resource, response)
            logger.info(
                f"Obtaining Worldcat matches for {len(resources)} {self.library} "
                "new resources completed."
            )

    def older_resources_check_sierra_status(self) -> None:
        """Check & update status of older resources if changed in Sierra."""
        for res_category, resources in self._iter_older_resources():
            statuses = self._check_resources_sierra_state(resources)
            for resource, response in statuses:
                self._add_sierra_status_to_db(resource, response)
            logger.info(
                f"Checking Sierra status of {len(resources)} {self.library} "
                f"{res_category} older resources completed."
            )

    def older_resources_check_worldcat(self) -> None:
        """Search older resources again dropping enhanced or deleted resources."""
        for res_category, resources in self._iter_older_resources():
            # perform WorldCat searches for open older resources
            matches = self._get_worldcat_brief_bib_matches(resources)
            for resource, response in matches:
                self._add_brief_bib_result_to_db(resource, response)
            logger.info(
                f"Obtaining WorldCat matches for {len(resources)} "
                f"{self.library} {res_category} older resources completed."
            )


class MaintenanceTasks:
    """Handle tasks completed during NightShift db maintenance."""

    def __init__(
        self,
        db_provider: DatabaseProvider,
        res_category: str,
        res_cat_data: ResCatByName,
    ) -> None:
        """Initialize a `MaintenanceTasks` instance.

        Args:
            db_provider: `DatabaseProvider` instance
            res_category: the name of a resource category
            res_cat_data: a `ResCatByName` object

        """
        self.db_provider = db_provider
        self.res_category = res_category
        self.res_cat_data = res_cat_data
        self.expiration_age = self.res_cat_data.queryDays[-1][1]

    def expired_resources_clean_up_db(self) -> None:
        """Retrieve expired resources and update database."""
        with self.db_provider.session_scope() as session:
            # record status change for statistical purposes in Event table
            resources = retrieve_expired_resources(
                session, self.res_cat_data.nid, self.expiration_age
            )
            for resource in resources:
                add_event(session, resource, status="expired")

            # change status in Resource table
            tally = set_resources_to_expired(
                session, self.res_cat_data.nid, age=self.expiration_age
            )
        logger.info(
            f"Changed {tally} {self.res_category} resource(s) status to 'expired'."
        )

    def expired_resources_delete(self) -> None:
        """Delete resources three months past expiration."""
        with self.db_provider.session_scope() as session:
            deletion_age = self.expiration_age + 90
            tally = delete_resources(session, self.res_cat_data.nid, deletion_age)
        logger.info(
            f"Deleted {tally} {self.res_category} resource(s) older than "
            f"{deletion_age} days from the database."
        )
