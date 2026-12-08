import datetime
import os
from typing import Any

import pytest
import requests
import yaml
from bookops_worldcat.errors import WorldcatRequestError
from paramiko import SFTPClient
from paramiko.ssh_exception import SSHException
from sqlalchemy import text

from nightshift.comms.worldcat import BriefBibResponse, Worldcat
from nightshift.constants import LIBRARIES, RESOURCE_CATEGORIES, ROTTEN_APPLES
from nightshift.datastore import (
    Base,
    DatabaseProvider,
    Library,
    OutputFile,
    ResCatById,
    ResCatByName,
    Resource,
    ResourceCategory,
    RottenApple,
    RottenAppleResource,
    SourceFile,
    WorldcatQuery,
)
from nightshift.datastore_transactions import parse_query_days


class FakeUtcNow(datetime.datetime):
    @classmethod
    def now(cls, tzinfo=datetime.UTC):
        return cls(2021, 1, 1, 17, 0, 0, 0, tzinfo=datetime.UTC)


@pytest.fixture(autouse=True)
def mock_env_vars(monkeypatch, caplog):
    caplog.set_level("DEBUG")
    monkeypatch.setenv("NYPL_PLATFORM_CLIENT", "app_client_id")
    monkeypatch.setenv("NYPL_PLATFORM_SECRET", "app_secret")
    monkeypatch.setenv("NYPL_PLATFORM_OAUTH", "outh_server")
    monkeypatch.setenv("NYPL_PLATFORM_ENV", "prod")
    monkeypatch.setenv("BPL_SOLR_CLIENT_KEY", "solr_key")
    monkeypatch.setenv("BPL_SOLR_ENDPOINT", "solr_endpoint")
    monkeypatch.setenv("WCNYP_KEY", "lib_key")
    monkeypatch.setenv("WCNYP_SECRET", "lib_secret")
    monkeypatch.setenv("WCNYP_SCOPE", "WorldCatMetadataAPI")
    monkeypatch.setenv("WCBPL_KEY", "lib_key")
    monkeypatch.setenv("WCBPL_SECRET", "lib_secret")
    monkeypatch.setenv("WCBPL_SCOPE", "WorldCatMetadataAPI")
    monkeypatch.setenv("SFTP_HOST", "sftp.fakehost.com")
    monkeypatch.setenv("SFTP_PORT", "22")
    monkeypatch.setenv("SFTP_USER", "nightshift")
    monkeypatch.setenv("SFTP_PASSW", "sftp_password")
    monkeypatch.setenv("SFTP_NS_SRC", "sierra_dumps_dir")
    monkeypatch.setenv("SFTP_NS_DST", "load_dir")
    monkeypatch.setenv("LOGGLY_TOKEN", "ns_token_here")
    monkeypatch.setenv("LOG_HANDLERS", "console,file,loggly")


@pytest.fixture
def stub_resource():
    today = datetime.datetime.now(datetime.UTC).date()
    return Resource(
        sierraId=11111111,
        libraryId=1,
        resourceCategoryId=1,
        sourceId=1,
        bibDate=today - datetime.timedelta(days=31),
        title="TITLE 1",
        status="bot_enhanced",
        fullBib=b'<?xml version=\'1.0\' encoding=\'UTF-8\'?>\n<entry xmlns="http://www.w3.org/2005/Atom">\n<content type="application/xml">\n<response xmlns="http://worldcat.org/rb" mimeType="application/vnd.oclc.marc21+xml">\n<record xmlns="http://www.loc.gov/MARC21/slim">\n<leader>00000cam a2200000Ia 4500</leader>\n<controlfield tag="001">ocn850939580</controlfield>\n<controlfield tag="003">OCoLC</controlfield>\n<controlfield tag="005">20190426152409.0</controlfield>\n<controlfield tag="008">120827s2012    nyua   a      000 f eng d</controlfield>\n<datafield tag="040" ind1=" " ind2=" ">\n<subfield code="a">OCPSB</subfield>\n<subfield code="b">eng</subfield>\n<subfield code="d">NYP</subfield>\n</datafield>\n<datafield tag="037" ind1=" " ind2=" ">\n<subfield code="a">123</subfield>\n<subfield code="b">Overdrive Inc.</subfield>\n</datafield>\n<datafield tag="020" ind1=" " ind2=" ">\n<subfield code="a">978123456789x</subfield>\n</datafield>\n<datafield tag="100" ind1="0" ind2=" ">\n<subfield code="a">OCLC RecordBuilder.</subfield>\n</datafield>\n<datafield tag="245" ind1="1" ind2="0">\n<subfield code="a">Record Builder Added This Test Record</subfield>\n<subfield code="c">spam.</subfield>\n</datafield>\n<datafield tag="300" ind1=" " ind2=" ">\n<subfield code="a">1 online resource</subfield>\n</datafield>\n<datafield tag="600" ind1="1" ind2="0">\n<subfield code="a">Foo.</subfield>\n</datafield>\n<datafield tag="710" ind1=" " ind2="0">\n<subfield code="a">Overdrive, Inc.</subfield>\n</datafield>\n<datafield tag="856" ind1="0" ind2="4">\n<subfield code="u">url_here</subfield>\n<subfield code="2">opac msg</subfield>\n</datafield>\n</record>\n</response>\n</content>\n<id>http://worldcat.org/oclc/850939580</id>\n<link href="http://worldcat.org/oclc/850939580"/>\n</entry>',
        oclcMatchNumber="850939580",
        enhanceTimestamp=today - datetime.timedelta(days=15),
        queries=[WorldcatQuery(match=True)],
        outputId=1,
    )


@pytest.fixture(scope="session")
def stub_res_cat_by_name():
    data = {}
    for k, v in RESOURCE_CATEGORIES.items():
        data[k] = ResCatByName(
            v["nid"],
            v["sierraBibFormatBpl"],
            v["sierraBibFormatNyp"],
            v["srcTags2Keep"].split(","),
            v["dstTags2Delete"].split(","),
            parse_query_days(v["queryDays"]),
        )
    return data


@pytest.fixture(scope="session")
def stub_res_cat_by_id():
    data = {}
    for k, v in RESOURCE_CATEGORIES.items():
        data[v["nid"]] = ResCatById(
            k,
            v["sierraBibFormatBpl"],
            v["sierraBibFormatNyp"],
            v["srcTags2Keep"].split(","),
            v["dstTags2Delete"].split(","),
            parse_query_days(v["queryDays"]),
        )
    return data


@pytest.fixture(scope="session")
def mock_db_env():
    mpatch = pytest.MonkeyPatch()
    if os.getenv("GITHUB_ACTIONS"):
        data = {
            "POSTGRES_HOST": "127.0.0.1",
            "POSTGRES_USER": "postgres",
            "POSTGRES_PASSWORD": "postgres",
            "POSTGRES_PORT": "5432",
            "POSTGRES_DB": "ns_db",
        }
    else:
        with open("tests/envar.yaml", "r") as f:
            data = yaml.safe_load(f)

    mpatch.setenv("POSTGRES_USER", data["POSTGRES_USER"])
    mpatch.setenv("POSTGRES_PASSWORD", data["POSTGRES_PASSWORD"])
    mpatch.setenv("POSTGRES_HOST", data["POSTGRES_HOST"])
    mpatch.setenv("POSTGRES_PORT", data["POSTGRES_PORT"])
    mpatch.setenv("POSTGRES_DB", data["POSTGRES_DB"])


@pytest.fixture(scope="session")
def session_db_provider(mock_db_env):
    """Initializes the provider and creates the schema ONCE for the entire test session."""
    conn = (
        f"postgresql://{os.getenv('POSTGRES_USER')}:{os.getenv('POSTGRES_PASSWORD')}@"
        f"{os.getenv('POSTGRES_HOST')}:{os.getenv('POSTGRES_PORT')}/{os.getenv('POSTGRES_DB')}"
    )
    provider = DatabaseProvider(conn)

    # Create tables once per run
    with provider.engine.begin() as connection:
        # If your models use Base.metadata.create_all:
        Base.metadata.create_all(connection)

    yield provider

    # Optional final session-level cleanup
    with provider.session_scope() as session:
        session.execute(text("DROP SCHEMA public CASCADE; CREATE SCHEMA public;"))
    provider.engine.dispose()


@pytest.fixture(scope="function")
def db_provider(session_db_provider):
    """
    Yields the session-level provider and performs ultra-fast table truncation
    between tests instead of dropping the schema.
    """
    yield session_db_provider

    # Fast cleanup: truncate tables in reverse topological order (or with CASCADE)
    with session_db_provider.session_scope() as session:
        session.execute(
            text(
                """
                TRUNCATE TABLE
                    event,
                    worldcat_query,
                    resource,
                    output_file,
                    source_file,
                    rotten_apple_resource,
                    rotten_apple,
                    resource_category,
                    library
                RESTART IDENTITY CASCADE;
                """
            )
        )


@pytest.fixture
def test_data_core(db_provider):
    with db_provider.session_scope() as session:
        for k, v in LIBRARIES.items():
            session.add(Library(nid=v["nid"], code=k))
        for k, v in RESOURCE_CATEGORIES.items():
            session.add(
                ResourceCategory(
                    nid=v["nid"],
                    name=k,
                    description=v["description"],
                    sierraBibFormatBpl=v["sierraBibFormatBpl"],
                    sierraBibFormatNyp=v["sierraBibFormatNyp"],
                    srcTags2Keep=v["srcTags2Keep"],
                    dstTags2Delete=v["dstTags2Delete"],
                    queryDays=v["queryDays"],
                )
            )
        for code, resource_cat_ids in ROTTEN_APPLES.items():
            ids = [
                RottenAppleResource(resourceCategoryId=RESOURCE_CATEGORIES[n]["nid"])
                for n in resource_cat_ids
            ]
            session.add(RottenApple(code=code, applicableResourceIds=ids))
        session.add(SourceFile(libraryId=1, handle="foo1.mrc"))
        session.add(SourceFile(libraryId=2, handle="foo2.mrc"))


@pytest.fixture
def test_data_rich(stub_resource, db_provider, test_data_core):
    with db_provider.session_scope() as session:
        session.add(OutputFile(libraryId=1, handle="spam.mrc"))
        session.add(stub_resource)


# SFTP / networked drive #############


class MockStat:
    def __init__(self):
        self.st_size = 1


class MockFile:
    def __enter__(self, *args, **kwargs):
        return self

    def __exit__(self, *args, **kwargs):
        pass

    def prefetch(self, *args, **kwargs):
        pass

    def read(self, *args, **kwargs):
        return b""

    def stat(self, *args, **kwargs):
        return MockStat()


@pytest.fixture
def mock_drive(monkeypatch, mocker):
    mock_obj = mocker.MagicMock()

    def mock_file(*args, **kwargs):
        return MockFile()

    def mock_listdir(*args, **kwargs):
        return ["NYP-bar-pout"]

    def mock_stat(*args, **kwargs):
        all_args = list(args) + list(kwargs.values())
        if "foo.mrc" in all_args or "load_dir/foo-01.mrc" in all_args:
            pass
        else:
            raise FileNotFoundError

    monkeypatch.setattr(SFTPClient, "_send_version", lambda *args, **kwargs: None)
    monkeypatch.setattr(SFTPClient, "_log", lambda *args, **kwargs: None)
    monkeypatch.setattr(SFTPClient, "file", mock_file)
    monkeypatch.setattr(SFTPClient, "close", lambda *args, **kwargs: None)
    monkeypatch.setattr(SFTPClient, "listdir", mock_listdir)
    monkeypatch.setattr(SFTPClient, "put", lambda *args, **kwargs: None)
    monkeypatch.setattr(SFTPClient, "stat", mock_stat)
    monkeypatch.setattr("nightshift.comms.storage.Transport", mock_obj)


@pytest.fixture
def mock_empty_sftp_client(monkeypatch, mock_drive):
    monkeypatch.setattr(SFTPClient, "from_transport", lambda *args, **kwargs: None)


@pytest.fixture
def mock_ssh_exception(monkeypatch, mock_drive):
    def mock_ssh_exception(self, *args, **kwargs):
        raise SSHException

    monkeypatch.setattr("nightshift.comms.storage.Transport", mock_ssh_exception)


@pytest.fixture
def mock_io_error(monkeypatch, mock_drive):
    def io_error(self, *args, **kwargs):
        raise OSError

    monkeypatch.setattr(SFTPClient, "put", io_error)
    monkeypatch.setattr(SFTPClient, "listdir", io_error)
    monkeypatch.setattr(SFTPClient, "file", io_error)


class MockHTTPResponse:
    def __init__(
        self,
        _content: bytes = b"some content here",
        _json: dict[str, Any] | None = None,
        reason: str = "foo",
        status_code: int = 200,
        url: str = "request_url_here",
    ):
        self._content = _content
        self._json = _json if _json else {}
        self.reason = reason
        self.status_code = status_code
        self.url = url

    @property
    def content(self) -> bytes:
        return self._content

    def json(self) -> dict[str, Any]:
        return self._json

    def raise_for_status(self) -> None:
        if self.status_code >= 400:
            raise requests.HTTPError


@pytest.fixture
def mock_400_response():
    return MockHTTPResponse(status_code=400)


# Worldcat fixtures ########


@pytest.fixture
def mock_token_error(monkeypatch, mock_400_response):
    monkeypatch.setattr(requests, "post", mock_400_response)


@pytest.fixture
def mock_token(monkeypatch):
    def mock_oauth_server_response(*args, **kwargs):
        expires_at = datetime.datetime.strftime(
            datetime.datetime.now(datetime.UTC) + datetime.timedelta(0, 1199),
            "%Y-%m-%d %H:%M:%SZ",
        )
        json_response = {
            "access_token": "token_string_here",
            "token_type": "bearer",
            "expires_at": expires_at,
            "scope": "scopes_here",
            "id_token": "token_string_here",
            "expires_in": 3600,
        }
        return MockHTTPResponse(status_code=200, _json=json_response)

    monkeypatch.setattr(datetime, "datetime", FakeUtcNow)
    monkeypatch.setattr(requests, "post", mock_oauth_server_response)


@pytest.fixture
def mock_worldcat_response(monkeypatch):
    json_response = {
        "numberOfRecords": 1,
        "briefRecords": [
            {
                "oclcNumber": "44959645",
                "title": "Pride and prejudice.",
                "creator": "Jane Austen",
                "date": "199u",
                "language": "eng",
                "generalFormat": "Book",
                "specificFormat": "Digital",
                "publisher": "Project Gutenberg",
                "publicationPlace": "Champaign, Ill.",
                "isbns": ["9780585013367"],
                "mergedOclcNumbers": ["818363152"],
                "catalogingInfo": {
                    "catalogingAgency": "DLC",
                    "transcribingAgency": "DLC",
                    "catalogingLanguage": "eng",
                    "levelOfCataloging": "8",
                },
            }
        ],
    }
    response = MockHTTPResponse(status_code=200, _json=json_response)

    def mock_api_response(*args, **kwargs):
        return response

    monkeypatch.setattr(requests.Session, "send", mock_api_response)
    return response


@pytest.fixture
def mock_worldcat_response_no_matches(monkeypatch):
    response = MockHTTPResponse(status_code=200, _json={"numberOfRecords": 0})

    def mock_api_response(*args, **kwargs):
        return response

    monkeypatch.setattr(requests.Session, "send", mock_api_response)
    return response


@pytest.fixture
def mock_worldcat_session_error(monkeypatch):
    def mock_error(self, *args, **kwargs):
        raise WorldcatRequestError("Timeout error")

    monkeypatch.setattr("requests.Session.send", mock_error)


@pytest.fixture
def stub_worldcat_session(mock_token, mock_worldcat_response):
    with Worldcat("NYP") as session:
        yield session


# NYPL Platform & BPL Solr fixtures ###


@pytest.fixture
def mock_platform_response(monkeypatch):
    response = MockHTTPResponse(
        _json={
            "data": {
                "id": "18578797",
                "deleted": False,
                "suppressed": False,
                "varFields": [
                    {
                        "fieldTag": "c",
                        "marcTag": "091",
                        "ind1": " ",
                        "ind2": " ",
                        "content": None,
                        "subfields": [{"tag": "a", "content": "SCI-FI"}],
                    }
                ],
            },
            "count": 1,
            "totalCount": 0,
            "statusCode": 200,
            "debugInfo": [],
        }
    )

    def mock_api_response(*args, **kwargs):
        return response

    monkeypatch.setattr(requests.Session, "get", mock_api_response)
    return response


@pytest.fixture
def mock_platform_record_oclc_origin(mock_platform_response):
    json_response = mock_platform_response.json()
    json_response["data"]["varFields"] = [{"marcTag": "003", "content": "OCoLC"}]
    return MockHTTPResponse(_json=json_response)


@pytest.fixture
def mock_platform_deleted_record(monkeypatch, mock_platform_response):
    json_response = mock_platform_response.json()
    json_response["data"]["deleted"] = True
    response = MockHTTPResponse(_json=json_response)

    def mock_api_response(*args, **kwargs):
        return response

    monkeypatch.setattr(requests.Session, "get", mock_api_response)
    return response


@pytest.fixture
def mock_platform_record_not_found():
    return MockHTTPResponse(status_code=404)


@pytest.fixture
def mock_platform_record_suppressed(mock_platform_response):
    json_response = mock_platform_response.json()
    json_response["data"]["suppressed"] = True
    json_response["data"]["varFields"] = [
        {"marcTag": "001", "content": "2010074825"},
        {"marcTag": "091", "subfields": [{"tag": "a", "content": "eNYPL"}]},
    ]
    return MockHTTPResponse(_json=json_response)


@pytest.fixture
def mock_solr_response(monkeypatch):
    response = MockHTTPResponse(
        _json={
            "response": {
                "numFound": 1,
                "start": 0,
                "numFoundExact": True,
                "docs": [
                    {
                        "id": "12234255",
                        "suppressed": False,
                        "deleted": False,
                        "call_number": "FOO",
                    }
                ],
            }
        }
    )

    def mock_api_response(*args, **kwargs):
        return response

    monkeypatch.setattr(requests.Session, "get", mock_api_response)
    return response


@pytest.fixture
def mock_solr_record_oclc_origin(mock_solr_response):
    json_response = mock_solr_response.json()
    json_response["response"]["docs"][0]["ss_marc_tag_003"] = "OCoLC"
    return MockHTTPResponse(_json=json_response)


@pytest.fixture
def mock_solr_record_suppressed(mock_solr_response):
    json_response = mock_solr_response.json()
    json_response["response"]["docs"][0]["suppressed"] = True
    json_response["response"]["docs"][0]["call_number"] = "eBOOK"
    return MockHTTPResponse(_json=json_response)


@pytest.fixture
def mock_solr_record_not_found(monkeypatch):
    json_response = {"numFound": 0, "start": 0, "numFoundExact": True, "docs": []}
    response = MockHTTPResponse(_json={"response": json_response})

    def mock_api_response(*args, **kwargs):
        return response

    monkeypatch.setattr(requests.Session, "get", mock_api_response)
    return response


@pytest.fixture
def mock_sierra_session_error(monkeypatch):
    def mock_api_response(*args, **kwargs):
        raise requests.Timeout

    monkeypatch.setattr(requests.Session, "get", mock_api_response)


@pytest.fixture
def mock_os_error(monkeypatch):
    def os_error(self, *args, **kwargs):
        raise OSError

    monkeypatch.setattr("builtins.open", os_error)


@pytest.fixture
def mock_os_error_on_remove(monkeypatch):
    def os_error(*args, **kwargs):
        raise OSError

    monkeypatch.setattr("os.remove", os_error)


@pytest.fixture
def mock_task_manager(
    monkeypatch,
    stub_resource,
    mock_drive,
    mock_token,
    mock_worldcat_response,
    mock_platform_response,
):
    now = datetime.datetime.now(datetime.UTC)

    def mock_resources(*args, **kwargs):
        return [stub_resource]

    def mock_output_file(*args, **kwargs):
        return OutputFile(nid=1, libraryId=1, handle="foo.mrc", timestamp=now)

    def mock_get_brief_bibs(*args, **kwargs):
        bib_response = BriefBibResponse(mock_worldcat_response)
        return [(stub_resource, bib_response)]

    def mock_resource(*args, **kwargs):
        return stub_resource

    def mock_rotten_apples(*args, **kwargs):
        return {1: ["UKAHL", "UAH", "FOO"], 2: ["UKAHL"], 3: ["UKAHL"]}

    def mock_processed_files(*args, **kwargs):
        return [SourceFile(nid=1, libraryId=1, handle="foo.mrc", timestamp=now)]

    def mock_source_file(*args, **kwargs):
        return SourceFile(nid=1, libraryId=1, handle="foo.mrc", timestamp=now)

    def mock_tally(*args, **kwargs):
        return 1

    def null_return(*args, **kwargs):
        pass

    monkeypatch.setattr(
        "nightshift.tasks.retrieve_open_matched_resources_with_full_bib", mock_resources
    )
    monkeypatch.setattr("nightshift.tasks.retrieve_new_resources", mock_resources)
    monkeypatch.setattr(
        "nightshift.tasks.retrieve_open_matched_resources_without_full_bib",
        mock_resources,
    )
    monkeypatch.setattr(
        "nightshift.tasks.retrieve_open_older_resources", mock_resources
    )
    monkeypatch.setattr(
        "nightshift.tasks.retrieve_processed_files", mock_processed_files
    )
    monkeypatch.setattr("nightshift.tasks.retrieve_expired_resources", mock_resources)
    monkeypatch.setattr("nightshift.tasks.set_resources_to_expired", mock_tally)
    monkeypatch.setattr("nightshift.tasks.delete_resources", mock_tally)
    monkeypatch.setattr("nightshift.tasks.retrieve_rotten_apples", mock_rotten_apples)
    monkeypatch.setattr("nightshift.tasks.add_output_file", mock_output_file)
    monkeypatch.setattr("nightshift.tasks.add_source_file", mock_source_file)
    monkeypatch.setattr("nightshift.tasks.update_resource", mock_resource)
    monkeypatch.setattr("nightshift.tasks.add_resource", mock_resource)
    monkeypatch.setattr("nightshift.tasks.add_event", null_return)
    monkeypatch.setattr("nightshift.tasks.retrieve_expired_resources", mock_resources)
    monkeypatch.setattr(Worldcat, "get_brief_bibs", mock_get_brief_bibs)
