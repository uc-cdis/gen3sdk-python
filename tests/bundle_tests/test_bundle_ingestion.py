import os
import sys
from unittest.mock import MagicMock, patch

import requests

from gen3.tools.bundle.ingest_manifest import (
    _replace_bundle_name_with_guid,
    ingest_bundle_manifest,
)

from cdislogging import get_logger

logging = get_logger(__name__)


def test_replace_bundle_name_with_guid():
    list_with_guid_name = [
        "bundleA",
        "bundleB",
        "05b30df8-20f4-4f61-b860-902ddb9ddf0b",
        "dg.xxxx/05b30df8-20f4-4f61-b860-902ddb9ddf0b",
    ]
    expected_list = [
        "51eea3c7-cbbb-4d32-9045-c626f302e1ef",
        "ba989365-43a3-4fa8-9360-5cdb7ef0179c",
        "05b30df8-20f4-4f61-b860-902ddb9ddf0b",
        "dg.xxxx/05b30df8-20f4-4f61-b860-902ddb9ddf0b",
    ]
    MAIN_DICT = {
        "bundleA": "51eea3c7-cbbb-4d32-9045-c626f302e1ef",
        "bundleB": "ba989365-43a3-4fa8-9360-5cdb7ef0179c",
    }
    list_with_guid = _replace_bundle_name_with_guid(list_with_guid_name, MAIN_DICT)
    assert list_with_guid == expected_list


def test_ingest_bundle_manifest_writes_out_manifest_file(tmp_path):
    """
    The output manifest is written to the path given in `out_manifest_file`
    """
    manifest = tmp_path / "manifest.csv"
    manifest.write_text(
        "bundle_name,ids\nA,dg.TEST/f2a39f98-6ae1-48a5-8d48-825a0c52a22b\n"
    )
    out_manifest = tmp_path / "out.csv"
    response = MagicMock(status_code=200)
    response.json.return_value = {"bundle_id": "51eea3c7-cbbb-4d32-9045-c626f302e1ef"}

    with patch(
        "gen3.tools.bundle.ingest_manifest.requests.post", return_value=response
    ):
        records = ingest_bundle_manifest(
            "https://example.com", str(manifest), out_manifest_file=str(out_manifest)
        )

    assert len(records) == 1
    assert "51eea3c7-cbbb-4d32-9045-c626f302e1ef" in out_manifest.read_text()


def test_valid_ingest_bundle_manifest(gen3_index, indexd_server, drs_endpoint):
    """
    Test valid manifest
    """
    # Create some indexd records to bundle
    rec1 = gen3_index.create_record(
        did="dg.TEST/f2a39f98-6ae1-48a5-8d48-825a0c52a22b",
        hashes={"md5": "a1234567891234567890123456789012"},
        size=123,
        acl=["DEV", "test"],
        authz=["/programs/DEV/projects/test"],
        urls=["s3://testaws/aws/test.txt", "gs://test/test.txt"],
    )
    rec2 = gen3_index.create_record(
        did="dg.TEST/1e9d3103-cbe2-4c39-917c-b3abad4750d2",
        hashes={"md5": "b1234567891234567890123456789012"},
        size=234,
        acl=["DEV", "test2"],
        authz=["/programs/DEV/projects/test2", "/programs/DEV/projects/test2bak"],
        urls=["gs://test/test.txt"],
        file_name="test.txt",
    )
    rec3 = gen3_index.create_record(
        did="dg.TEST/ed8f4658-6acd-4f96-9dd8-3709890c959e",
        hashes={"md5": "e1234567891234567890123456789012"},
        size=345,
        acl=["DEV", "test3"],
        authz=["/programs/DEV/projects/test3", "/programs/DEV/projects/test3bak"],
        urls=["gs://test/test3.txt"],
    )

    records = ingest_bundle_manifest(
        indexd_server.baseurl,
        "./tests/bundle_tests/valid_manifest.csv",
        manifest_file_delimiter=",",
        auth=("user", "user"),
    )

    # 6 bundles in the manfiest
    assert len(records) == 6

    resp = requests.get(
        "{}/ga4gh/drs/v1/objects/dg.xxxx/590ee63d-2790-477a-bbf8-d53873ca4933".format(
            drs_endpoint
        )
    )
    assert resp.status_code == 200

    resp1 = requests.get("{}/bundle".format(drs_endpoint))
    assert resp1.status_code == 200
    res1 = resp1.json()
    assert len(res1["records"]) == 6

    for record in res1["records"]:
        assert record["name"] in ["A", "B", "C", "D", "E", "F"]

    resp2 = requests.get(
        "{}/ga4gh/drs/v1/objects/dg.xxxx/e366dbca-3c7f-4be6-86e4-c1f8f3e4189d".format(
            drs_endpoint
        )
    )
    rec2 = resp2.json()
    for checksum in rec2["checksums"]:
        assert checksum in [
            {"type": "md5", "checksum": "14d2e36323ad8d37423bb76347128234"},
            {
                "type": "sha256",
                "checksum": "3319c07dea1628afaefe76de8ac867cfece7e2bfebacb6432f69a44111536e0f",
            },
        ]

    resp3 = requests.get(
        "{}/ga4gh/drs/v1/objects/dg.xxxx/590ee63d-2790-477a-bbf8-d53873ca4933".format(
            drs_endpoint
        )
    )
    rec3 = resp3.json()
    for checksum in rec3["checksums"]:
        assert checksum in [
            {"type": "md5", "checksum": "14d2e36323ad8d37423bb76347128234"},
            {
                "type": "sha256",
                "checksum": "3319c07dea1628afaefe76de8ac867cfece7e2bfebacb6432f69a44111536e0f",
            },
        ]


def test_invalid_ingest_bundle_manifest(gen3_index, indexd_server, drs_endpoint):
    """
    Test invalid manifest
    """
    # Create some indexd records to bundle
    rec1 = gen3_index.create_record(
        did="dg.TEST/f2a39f98-6ae1-48a5-8d48-825a0c52a22b",
        hashes={"md5": "a1234567891234567890123456789012"},
        size=123,
        acl=["DEV", "test"],
        authz=["/programs/DEV/projects/test"],
        urls=["s3://testaws/aws/test.txt", "gs://test/test.txt"],
    )
    rec2 = gen3_index.create_record(
        did="dg.TEST/1e9d3103-cbe2-4c39-917c-b3abad4750d2",
        hashes={"md5": "b1234567891234567890123456789012"},
        size=234,
        acl=["DEV", "test2"],
        authz=["/programs/DEV/projects/test2", "/programs/DEV/projects/test2bak"],
        urls=["gs://test/test.txt"],
        file_name="test.txt",
    )
    rec3 = gen3_index.create_record(
        did="dg.TEST/ed8f4658-6acd-4f96-9dd8-3709890c959e",
        hashes={"md5": "e1234567891234567890123456789012"},
        size=345,
        acl=["DEV", "test3"],
        authz=["/programs/DEV/projects/test3", "/programs/DEV/projects/test3bak"],
        urls=["gs://test/test3.txt"],
    )

    records = ingest_bundle_manifest(
        indexd_server.baseurl,
        "./tests/bundle_tests/invalid_manifest.csv",
        manifest_file_delimiter=",",
        auth=("user", "user"),
    )

    assert records == None

    resp = requests.get(
        "{}/ga4gh/drs/v1/objects/dg.xxxx/590ee63d-2790-477a-bbf8-d53873ca4933".format(
            drs_endpoint
        )
    )
    assert resp.status_code == 404

    resp1 = requests.get("{}/bundle".format(drs_endpoint))
    rec1 = resp1.json()
    assert len(rec1["records"]) == 0
