"""Top level processes to be performed by the app."""

import logging

from nightshift.datastore import DatabaseProvider
from nightshift.datastore_transactions import library_by_id, resource_category_by_name
from nightshift.tasks import MaintenanceTasks, Tasks

logger = logging.getLogger("nightshift")


def process_resources(db_provider: DatabaseProvider) -> None:
    """Process newly added and older, not enhanced yet resources.

    Ingests brief bibliographic and order records exported from Sierra and searches
    WorldCat to find good full records to be used to upgrade Sierra bib. Performs
    such searches several times until a match is found or a record ages out from the
    process. Finally, outputs enhanced records to SFTP/shared drive as a MARC21 file.

    1. Discovers new Sierra dump files on SFTP and adds records to the database.
        A Sierra Scheduler job should be configured to create a list of newly added
        records that needs automated cataloging, and to export such records to SFTP.
    2. Searches WorldCat for these newly added resources and records any matching
        OCLC numbers.
    3. Selects older, not enhanced yet resources that can be queried in WorldCat
        according to their schedule (encoded in 'queryDays' of the
        `constants.RESOURCE_CATEGORIES`) and checks via NYPL Platform or
        BPL Solr API if their status have changed since previous query (enhanced
        by staff, deleted, or suppressed). Records changes in status in the database.
    4. Selects again older and not enhanced resources and searches for matches in
        WorldCat. Records any matching OCLC numbers.
    5. Downloads full bibliographic records for resources that were successfully matched
    6. Manipulates, serializes to MARC21 and outputs to SFTP resources with full bibs
        from WorldCat
    7. Updates status of resources that were successfully output to SFTP completing the
        process.

    """
    with db_provider.session_scope() as session:
        lib_idx = library_by_id(session)
        res_cat = resource_category_by_name(session)

    for lib_nid, library in lib_idx.items():
        logger.info(f"Processing {library} resources.")

        # initiate Task client for the library
        tasks = Tasks(db_provider, library, lib_nid, res_cat)

        # ingest new resources
        tasks.new_resources_add_to_db()

        # search newly added resources
        tasks.new_resources_check_worldcat()

        # check & update status of older resources if changed in Sierra
        tasks.older_resources_check_sierra_status()

        # search older resources again dropping resources already enhanced or deleted
        tasks.older_resources_check_worldcat()

        # perform download of full records for matched resources
        tasks.all_resources_download_full_bibs()

        # serialize as MARC21 and output to a file of enhanced bibs
        tasks.all_resources_export_enhanced_bibs()


def perform_db_maintenance(db_provider: DatabaseProvider) -> None:
    """Mark resources as expired or delete them if past certain age."""
    with db_provider.session_scope() as db_session:
        res_cat = resource_category_by_name(db_session)

    for res_category, res_cat_data in res_cat.items():
        tasks = MaintenanceTasks(db_provider, res_category, res_cat_data)
        tasks.expired_resources_clean_up_db()
        tasks.expired_resources_delete()
