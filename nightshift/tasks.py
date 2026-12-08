"""Manages tasks performed by NightShift application."""

import io
import logging
import os
from collections.abc import Callable, Iterator
from datetime import UTC, datetime
from functools import cached_property

from nightshift.comms.sierra_search_platform import BplSolr, NypPlatform
from nightshift.comms.storage import Drive, get_credentials
from nightshift.comms.worldcat import Worldcat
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

    def _check_resources_sierra_state(self, resources: list[Resource]) -> None:
        """Update status of records in DB based on Sierra status/suppression."""
        logger.info(
            f"Checking {self.library} Sierra status for {len(resources)} resources."
        )

        with self.sierra_platform_factory() as sierra_platform:
            for resource in resources:
                response = sierra_platform.get_sierra_bib(resource.sierraId)
                status = response.status

                with self.db_provider.session_scope() as session:
                    update_resource(
                        session,
                        resource.sierraId,
                        resource.libraryId,
                        suppressed=response.is_suppressed,
                        status=status,
                    )
                    if status in ("staff_enhanced", "staff_deleted"):
                        add_event(session, resource, status)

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
        temp_file, enhanced_resources = self._manipulate_and_serialize_bibs(
            resource_category, resources
        )
        remote_file = self._transfer_to_drive(resource_category, temp_file)
        self._update_status_to_upgraded(remote_file, enhanced_resources)

    def _get_worldcat_brief_bib_matches(self, resources: list[Resource]) -> None:
        """Query Worldcat for given resources and persist responses in the database.

        Args:
            resources:                      list of `nightshift.datastore.Resource`
                                            instances

        """
        logger.info(
            f"Searching Worldcat for brief records for {len(resources)} resources."
        )

        with Worldcat(self.library) as worldcat:
            results = worldcat.get_brief_bibs(
                resources, rotten_apples=self.rotten_apples
            )
            for resource, response in results:
                with self.db_provider.session_scope() as session:
                    if response.is_match:
                        instance = update_resource(
                            session,
                            resource.sierraId,
                            resource.libraryId,
                            oclcMatchNumber=response.oclc_number,
                        )
                        instance.queries.append(
                            WorldcatQuery(
                                resourceId=resource.nid,
                                match=True,
                                response=response.as_json,
                            )
                        )
                        add_event(session, resource, status="worldcat_hit")
                    else:
                        db_res = update_resource(
                            session, resource.sierraId, resource.libraryId
                        )
                        db_res.queries.append(
                            WorldcatQuery(
                                resourceId=resource.nid,
                                match=False,
                                response=response.as_json,
                            )
                        )
                        add_event(session, resource, status="worldcat_miss")

    def _get_worldcat_full_bibs(self, resources: list[Resource]) -> None:
        """Retrieve full bib records from MetadataAPI and save responses to the db."""
        logger.info(
            f"Downloading full records from WorldCat for {len(resources)} resources."
        )
        with Worldcat(self.library) as worldcat:
            results = worldcat.get_full_bibs(resources)
            for resource, response in results:
                with self.db_provider.session_scope() as session:
                    update_resource(
                        session, resource.sierraId, resource.libraryId, fullBib=response
                    )

    def _ingest_single_file(self, handle: str, marc_target: io.BytesIO) -> None:
        """Fetch, parse, and persist a single MARC file from SFTP."""
        marc_reader = BibReader(marc_target, self.library, self.libraryId, self.res_cat)

        with self.db_provider.session_scope() as session:
            file_record = add_source_file(session, self.libraryId, handle)
            logger.debug(f"Added SourceFile record for '{handle}': {file_record}")

            count = 0
            for count, resource in enumerate(marc_reader, start=1):
                resource.sourceId = file_record.nid
                add_resource(session, resource)

            logger.info(f"Ingested {count} records from the file '{handle}")

    def _isolate_unprocessed_files(self, drive: Drive) -> list[str]:
        """Find unprocessed files on SFTP drive.

        Compares db SourceFile record handles with handles retrieved from the drive.
        """
        remote_files = drive.list_src_directory()
        library_remote_files = [
            file for file in remote_files if self.library in file and "-pout" in file
        ]
        logger.debug(
            f"Found following remote files for {self.library}: {library_remote_files}."
        )

        with self.db_provider.session_scope() as session:
            proc_files = retrieve_processed_files(session, self.libraryId)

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
    ) -> tuple[str | None, list[Resource]]:
        """Merge Sierra records with WorldCat records and serialize them to MARC.

        Args:
            resource_category:              name of resource category ('ebook', etc.)
            resources:                      list of `nightshift.datastore.Resource`
                                            instances
            out_fh:                         path of the file where records are saved

        Returns:
            tuple (output file, list of enhanced resources)

        """
        enhanced_resources = []
        skipped_resources = []

        try:
            os.remove(out_fh)
        except FileNotFoundError:
            pass
        except OSError as exc:
            logger.error(
                f"Unable to empty temp file '{out_fh}' before appending MARC "
                f"records. Error {exc}"
            )
            raise

        for resource in resources:
            logger.info(f"Enhancing {self.library} Sierra bib # b{resource.sierraId}a.")
            be = BibEnhancer(resource, self.library, self.res_cat_idx)
            be.manipulate()
            if be.is_acceptable():
                be.save2file(out_fh)
                logger.debug(
                    f"{self.library} b{resource.sierraId}a has been output "
                    f"to '{out_fh}'."
                )
                enhanced_resources.append(resource)
            else:
                with self.db_provider.session_scope() as session:
                    update_resource(
                        session,
                        resource.sierraId,
                        resource.libraryId,
                        oclcMatchNumber=None,
                        fullBib=None,
                    )
                logger.warning(
                    f"{self.library} b{resource.sierraId}a enhancement incomplete. "
                    "Skipping."
                )
                skipped_resources.append(resource)

        logger.info(
            f"Enhanced and serialized {len(enhanced_resources)} and skipped "
            f"{len(skipped_resources)} {self.library} {resource_category} record(s)."
        )

        if len(enhanced_resources) > 0:
            return (out_fh, enhanced_resources)
        return (None, enhanced_resources)

    def _transfer_to_drive(
        self, resource_category: str, src_file: str | None
    ) -> str | None:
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
            if src_file is not None:
                return drive.output_file(src_file, remote_file_name_base)
            logger.info("No source file to output to SFTP.")
        return None

    def _update_status_to_upgraded(
        self, out_file_handle: str | None, resources: list[Resource]
    ) -> None:
        """Upgrade status to "bot_enhanced" for given resources and record file id.

        Adds appropriate event record to the database.

        Args:
            out_file_handle:                handle of the output file
            resources:                      list of `nightshift.datastore.Resource`
                                            instances

        """
        if out_file_handle is None:
            logger.info(
                "Skipping resources enhancement status update. "
                "No SFTP output file this time."
            )
            return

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

    def check_older_resources(self) -> None:
        """Check & update status of older resources if changed in Sierra."""
        for res_category, resources in self._iter_older_resources():
            self._check_resources_sierra_state(resources)
            logger.info(
                f"Checking Sierra status of {len(resources)} {self.library} "
                f"{res_category} older resources completed."
            )

    def ingest_new_files(self) -> None:
        """Import resources from newly added SFTP files to the database."""
        drive_creds = get_credentials()
        with Drive(*drive_creds) as drive:
            unproc_files = self._isolate_unprocessed_files(drive)
            logger.info(f"Found following unprocessed files: {unproc_files}.")

            for handle in unproc_files:
                marc_target = drive.fetch_file(handle)
                self._ingest_single_file(handle, marc_target)
        logger.info(f"New {self.library} remote files have been ingested.")

    def process_new_resources(self) -> None:
        """Search newly added resources."""
        with self.db_provider.session_scope() as session:
            resources = retrieve_new_resources(session, self.libraryId)

        if resources:
            self._get_worldcat_brief_bib_matches(resources)
            logger.info(
                f"Obtaining Worldcat matches for {len(resources)} {self.library} "
                "new resources completed."
            )

    def process_older_resources(self) -> None:
        """Search older resources again dropping enhanced or deleted resources."""
        for res_category, resources in self._iter_older_resources():
            # perform WorldCat searches for open older resources
            self._get_worldcat_brief_bib_matches(resources)
            logger.info(
                f"Obtaining WorldCat matches for {len(resources)} "
                f"{self.library} {res_category} older resources completed."
            )

    def download_full_bibs(self) -> None:
        """Perform download of full records for matched resources."""
        with self.db_provider.session_scope() as session:
            resources = retrieve_open_matched_resources_without_full_bib(
                session, self.libraryId
            )
        if resources:
            self._get_worldcat_full_bibs(resources)
            logger.info(
                f"Downloading {len(resources)} {self.library} "
                "full records from WorldCat completed."
            )

    def export_enhanced_bibs(self) -> None:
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

    def clean_up_expired_resources(self) -> None:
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

    def delete_old_resources(self) -> None:
        """Delete resources three months past expiration."""
        with self.db_provider.session_scope() as session:
            deletion_age = self.expiration_age + 90
            tally = delete_resources(session, self.res_cat_data.nid, deletion_age)
        logger.info(
            f"Deleted {tally} {self.res_category} resource(s) older than "
            f"{deletion_age} days from the database."
        )
