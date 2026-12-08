import pytest

from nightshift.comms.sierra_search_platform import SearchResponse
from nightshift.marc.marc_writer import BibEnhancer
from nightshift.tasks import MaintenanceTasks, Tasks


class TestTasks:
    @pytest.mark.parametrize("library, lib_id", [("NYP", 1), ("BPL", 2)])
    def test_tasks(
        self, db_provider, library, lib_id, stub_res_cat_by_name, mock_task_manager
    ):
        tasks = Tasks(db_provider, library, lib_id, stub_res_cat_by_name)
        assert tasks.rotten_apples == {
            1: ["UKAHL", "UAH", "FOO"],
            2: ["UKAHL"],
            3: ["UKAHL"],
        }
        assert list(tasks.res_cat_idx.keys()) == [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11]

    def test_tasks_invalid_library_arg(self, caplog):
        with pytest.raises(ValueError):
            Tasks(None, "QPL", 3, {})
        assert (
            "Invalid library argument passed: 'QPL'. Must be 'NYP' or 'BPL'"
            in caplog.text
        )

    def test_new_resources_add_to_db(
        self, db_provider, mock_task_manager, stub_res_cat_by_name, caplog
    ):
        tasks = Tasks(db_provider, "NYP", 1, stub_res_cat_by_name)
        tasks.new_resources_add_to_db()
        assert "Found following unprocessed files: ['NYP-bar-pout']." in caplog.text

    def test_new_resources_check_worldcat(
        self, db_provider, stub_res_cat_by_name, mock_task_manager, caplog
    ):
        tasks = Tasks(db_provider, "NYP", 1, stub_res_cat_by_name)
        tasks.new_resources_check_worldcat()
        assert (
            "Obtaining Worldcat matches for 1 NYP new resources completed."
            in caplog.text
        )

    def test_older_resources_check_sierra_status_sierra_state(
        self, db_provider, stub_res_cat_by_name, mock_task_manager, caplog
    ):
        tasks = Tasks(db_provider, "NYP", 1, stub_res_cat_by_name)
        tasks.older_resources_check_sierra_status()
        assert (
            "Checking Sierra status of 1 NYP ebook older resources completed."
            in caplog.text
        )

    def test_older_resources_check_sierra_status_sierra_state_open(
        self, db_provider, stub_res_cat_by_name, mock_task_manager, monkeypatch, caplog
    ):
        def mock_get_status(*args, **kwargs):
            return "open"

        monkeypatch.setattr(SearchResponse, "status", mock_get_status)
        tasks = Tasks(db_provider, "NYP", 1, stub_res_cat_by_name)
        tasks.older_resources_check_sierra_status()
        assert (
            "Checking Sierra status of 1 NYP ebook older resources completed."
            in caplog.text
        )

    def test_older_resources_check_worldcat(
        self, db_provider, stub_res_cat_by_name, mock_task_manager, caplog
    ):
        tasks = Tasks(db_provider, "NYP", 1, stub_res_cat_by_name)
        tasks.older_resources_check_worldcat()
        assert (
            "Obtaining WorldCat matches for 1 NYP ebook older resources completed."
            in caplog.text
        )

    def test_all_resources_download_full_bibs(
        self, db_provider, stub_res_cat_by_name, mock_task_manager, caplog
    ):
        tasks = Tasks(db_provider, "NYP", 1, stub_res_cat_by_name)
        tasks.all_resources_download_full_bibs()
        assert "Downloading 1 NYP full records from WorldCat completed." in caplog.text

    def test_all_resources_export_enhanced_bibs(
        self, caplog, mock_task_manager, db_provider, stub_res_cat_by_name
    ):
        tasks = Tasks(db_provider, "NYP", 1, stub_res_cat_by_name)
        tasks.all_resources_export_enhanced_bibs()

        assert "NYP b11111111a has been output to 'temp.mrc'." in caplog.text
        assert (
            "Enhanced and serialized 1 and skipped 0 NYP ebook record(s)."
            in caplog.text
        )
        assert "Updating 1 resources status to 'bot_enhanced'." in caplog.text
        assert "Enhancement and serialization of NYP ebook complete." in caplog.text

    def test_all_resources_export_enhanced_bibs_no_new_file(
        self, caplog, db_provider, stub_res_cat_by_name, mock_task_manager, monkeypatch
    ):
        def mock_manipulate_bibs(*args, **kwargs):
            return (None, [])

        monkeypatch.setattr(
            Tasks, "_manipulate_and_serialize_bibs", mock_manipulate_bibs
        )

        tasks = Tasks(db_provider, "NYP", 1, stub_res_cat_by_name)
        tasks.all_resources_export_enhanced_bibs()
        assert "No source file to output to SFTP." in caplog.text
        assert (
            "Enhancement and serialization of NYP ebooks complete." not in caplog.text
        )

    def test_all_resources_export_enhanced_bibs_enhancement_failed(
        self, caplog, db_provider, stub_res_cat_by_name, mock_task_manager, monkeypatch
    ):
        def mock_is_acceptable(*args, **kwargs):
            return False

        monkeypatch.setattr(BibEnhancer, "is_acceptable", mock_is_acceptable)

        tasks = Tasks(db_provider, "NYP", 1, stub_res_cat_by_name)
        tasks.all_resources_export_enhanced_bibs()
        assert "Enhancing NYP Sierra bib # b11111111a." in caplog.text
        assert "NYP b11111111a has been output to 'temp.mrc'." not in caplog.text
        assert "NYP b11111111a enhancement incomplete. Skipping." in caplog.text


class TestMaintenanceTasks:
    def test_maintenance_tasks(self, db_provider, stub_res_cat_by_name):
        tasks = MaintenanceTasks(
            db_provider=db_provider,
            res_category="ebook",
            res_cat_data=stub_res_cat_by_name["ebook"],
        )
        assert tasks.expiration_age == 180

    def test_expired_resources_clean_up_db(
        self, db_provider, stub_res_cat_by_name, mock_task_manager, caplog
    ):
        tasks = MaintenanceTasks(
            db_provider=db_provider,
            res_category="ebook",
            res_cat_data=stub_res_cat_by_name["ebook"],
        )
        tasks.expired_resources_clean_up_db()
        assert "Changed 1 ebook resource(s) status to 'expired'." in caplog.text

    def test_expired_resources_delete(
        self, db_provider, stub_res_cat_by_name, mock_task_manager, caplog
    ):
        tasks = MaintenanceTasks(
            db_provider=db_provider,
            res_category="ebook",
            res_cat_data=stub_res_cat_by_name["ebook"],
        )
        tasks.expired_resources_delete()
        assert (
            "Deleted 1 ebook resource(s) older than 270 days from the database."
            in caplog.text
        )
