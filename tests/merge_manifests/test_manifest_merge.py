import csv
import itertools
import pytest
from gen3.tools.indexing.merge_manifests import merge_bucket_manifests
from gen3.tools.utils import MD5_STANDARD_KEY, GUID_STANDARD_KEY


def test_regular_merge_bucket_manifests():
    """
    Test that the output manifest produced by merge_bucket_manifests for a
    given input directory matches the expected output manifest.
    """
    merge_bucket_manifests(
        directory="tests/merge_manifests/regular/input/",
        output_manifest="tests/outputs/merged-output-test-manifest.tsv",
        columns_with_arrays=["extra_data", "more_data", "some_additional_data"],
    )
    assert _get_tsv_data(
        "tests/outputs/merged-output-test-manifest.tsv"
    ) == _get_tsv_data(
        "tests/merge_manifests/regular/expected-merged-output-manifest.tsv"
    )


def test_writing_to_csv():
    """
    Test that output manifest can be written as csv.
    """
    merge_bucket_manifests(
        directory="tests/merge_manifests/regular/input/",
        output_manifest="tests/outputs/merged-output-test-manifest.csv",
        columns_with_arrays=["extra_data", "more_data", "some_additional_data"],
    )
    assert _get_tsv_data(
        "tests/outputs/merged-output-test-manifest.csv", ","
    ) == _get_tsv_data(
        "tests/merge_manifests/regular/expected-merged-output-manifest.tsv"
    )


def test_multiple_guids_per_hash():
    """
    Test multiple guids per hash.
    """
    merge_bucket_manifests(
        directory="tests/merge_manifests/multiple_guids_per_hash/input",
        output_manifest="tests/outputs/merged-output-test-manifest.tsv",
        columns_with_arrays=["extra_data", "more_data", "some_additional_data"],
        allow_mult_guids_per_hash=True,
    )
    assert _get_tsv_data(
        "tests/outputs/merged-output-test-manifest.tsv"
    ) == _get_tsv_data(
        "tests/merge_manifests/multiple_guids_per_hash/expected-merged-output-manifest.tsv"
    )


@pytest.mark.parametrize("order", list(itertools.permutations(range(3))))
def test_multiple_guids_per_hash_any_file_order(tmp_path, order):
    """
    Test that no URL is lost when a GUID shows up in more than one manifest and
    another GUID has the same hash, whatever order the manifests are read in.
    """
    rows = [
        ("dg/123", "s3://bucket/cats"),
        ("dg/124", "s3://bucket/dogs"),
        ("dg/123", "gs://bucket/cats"),
    ]
    input_dir = tmp_path / "input"
    input_dir.mkdir()
    for file_number, row_number in enumerate(order):
        guid, url = rows[row_number]
        (input_dir / f"manifest{file_number}.tsv").write_text(
            "guid\tmd5\tsize\turls\n"
            f"{guid}\tf7cbeb4f7fcc139d95cb9cc1cf0696ec\t42\t{url}\n"
        )

    output_manifest = tmp_path / "output.tsv"
    merge_bucket_manifests(
        directory=str(input_dir),
        output_manifest=str(output_manifest),
        allow_mult_guids_per_hash=True,
    )

    with open(output_manifest) as file:
        urls = {
            row["guid"]: set(row["urls"].split())
            for row in csv.DictReader(file, delimiter="\t")
        }
    assert urls == {
        "dg/123": {"s3://bucket/cats", "gs://bucket/cats"},
        "dg/124": {"s3://bucket/dogs"},
    }


def test_same_guid_for_same_hash():
    """
    Test input manifests with rows having matching guids, md5, and size.
    """
    merge_bucket_manifests(
        directory="tests/merge_manifests/same_guid_for_same_hash/input",
        output_manifest="tests/outputs/merged-output-test-manifest.tsv",
        columns_with_arrays=["extra_data", "more_data", "some_additional_data"],
        allow_mult_guids_per_hash=True,
    )
    assert _get_tsv_data(
        "tests/outputs/merged-output-test-manifest.tsv"
    ) == _get_tsv_data(
        "tests/merge_manifests/same_guid_for_same_hash/expected-merged-output-manifest.tsv"
    )


def test_column_mismatch():
    """
    Test that rearranged columns within manifests with different names match up
    """

    merge_bucket_manifests(
        directory="tests/merge_manifests/column_mismatch/input",
        output_manifest="tests/outputs/merged-output-test-manifest.tsv",
    )
    tsv_data = _get_tsv_data("tests/outputs/merged-output-test-manifest.tsv")
    expected = _get_tsv_data(
        "tests/merge_manifests/column_mismatch/expected-merged-output-manifest.tsv"
    )
    assert tsv_data == expected


def test_multiple_urls():
    """
    Test input manifest having a row with multiple urls.
    """
    merge_bucket_manifests(
        directory="tests/merge_manifests/multiple_urls/input",
        output_manifest="tests/outputs/merged-output-test-manifest.tsv",
        columns_with_arrays=["extra_data", "more_data", "some_additional_data"],
    )
    assert _get_tsv_data(
        "tests/outputs/merged-output-test-manifest.tsv"
    ) == _get_tsv_data(
        "tests/merge_manifests/multiple_urls/expected-merged-output-manifest.tsv"
    )


def test_duplicate_values():
    """
    Test two input manifests having duplicate values ("sushi" in manifest2.tsv
    and manifest3.tsv)
    """
    merge_bucket_manifests(
        directory="tests/merge_manifests/duplicate_values/input",
        output_manifest="tests/outputs/merged-output-test-manifest.tsv",
        columns_with_arrays=["extra_data", "more_data", "some_additional_data", "food"],
    )
    assert _get_tsv_data(
        "tests/outputs/merged-output-test-manifest.tsv"
    ) == _get_tsv_data(
        "tests/merge_manifests/duplicate_values/expected-merged-output-manifest.tsv"
    )


def test_size_mismatch():
    """
    Test that an error is raised when two manifests have rows with same md5 but
    different sizes.
    """
    with pytest.raises(csv.Error):
        merge_bucket_manifests(
            directory="tests/merge_manifests/size_mismatch/input",
            output_manifest="tests/outputs/merged-output-test-manifest.tsv",
            columns_with_arrays=["extra_data", "more_data", "some_additional_data"],
        )


def test_no_guid_input_order():
    """
    Test merging two input manifests with that have the same md5, but one has no guid.
    Ensure that the order of the input results in the same correct output.
    """
    file_order_1 = [
        "tests/merge_manifests/no_guid_same_md5_order/input/manifest_with_guid.tsv",
        "tests/merge_manifests/no_guid_same_md5_order/input/manifest_WITHOUT_guid.tsv",
    ]
    file_order_2 = [
        "tests/merge_manifests/no_guid_same_md5_order/input/manifest_WITHOUT_guid.tsv",
        "tests/merge_manifests/no_guid_same_md5_order/input/manifest_with_guid.tsv",
    ]
    merge_bucket_manifests(
        files=file_order_1,
        output_manifest_file_delimiter=None,
        output_manifest="tests/outputs/merged-output-test-manifest.tsv",
    )
    assert _get_tsv_data(
        "tests/outputs/merged-output-test-manifest.tsv"
    ) == _get_tsv_data(
        "tests/merge_manifests/no_guid_same_md5_order/expected-merged-output-manifest.tsv"
    )
    merge_bucket_manifests(
        files=file_order_2,
        output_manifest_file_delimiter=None,
        output_manifest="tests/outputs/merged-output-test-manifest.tsv",
    )
    assert _get_tsv_data(
        "tests/outputs/merged-output-test-manifest.tsv"
    ) == _get_tsv_data(
        "tests/merge_manifests/no_guid_same_md5_order/expected-merged-output-manifest.tsv"
    )


def _get_tsv_data(manifest, delimiter="\t"):
    """
    Returns a list of rows sorted by md5 for the given manifest.
    """
    csv_data = list()
    with open(manifest) as f:
        rows = []
        reader = csv.DictReader(f, delimiter=delimiter)
        fieldnames = reader.fieldnames
        for row in reader:
            rows.append(dict({k: sorted(v.split(" ")) for k, v in row.items()}))

    return sorted(
        rows, key=lambda row: (row[MD5_STANDARD_KEY][0], row[GUID_STANDARD_KEY][0])
    )
