"""Tests for BIDS entity parsing, validation, formatting, and entity helpers."""

import logging
from typing import Any, NamedTuple

import pytest
from bids2table._entities import (
    format_bids_path,
    get_file_entity_prefixes,
    get_root_entity_types,
    parse_bids_entities,
    validate_bids_entities,
)
from bids2table._schema import BIDSSchemaAdapter


class ExampleCase(NamedTuple):
    """A single BIDS entity test case with expected valid/extra splits."""

    path: str
    valid_entities: dict[str, Any]
    extra_entities: dict[str, Any]


EXAMPLES = [
    ExampleCase(
        "dataset/sub-A01/ses-B02/func/sub-A01_ses-B02_task-rest_run-1_bold.nii.gz",
        {
            "sub": "A01",
            "ses": "B02",
            "task": "rest",
            "run": 1,
            "datatype": "func",
            "suffix": "bold",
            "ext": ".nii.gz",
        },
        {},
    ),
    ExampleCase(
        "sub-A01/func/sub-A01_task-rest_run-1_bold.nii.gz",
        {
            "sub": "A01",
            "task": "rest",
            "run": 1,
            "datatype": "func",
            "suffix": "bold",
            "ext": ".nii.gz",
        },
        {},
    ),
    ExampleCase(
        "sub-A01_extraKey-true_extraKeyNoValue_bold.nii",
        {"sub": "A01", "suffix": "bold", "ext": ".nii"},
        {"extraKey": "true"},
    ),
    ExampleCase(
        "sub-A01_noExt",
        {"sub": "A01", "suffix": "noExt"},
        {},
    ),
    ExampleCase(
        "sub-A01_no-suffix",
        {"sub": "A01"},
        {"no": "suffix"},
    ),
]


@pytest.fixture(params=EXAMPLES)
def bids_example(request: pytest.FixtureRequest) -> ExampleCase:
    """Yield each ``ExampleCase`` as a separate test parameter."""
    return request.param


def test_parse_validate_bids_entities(bids_example: ExampleCase):
    """Verify parsing and schema-aware validation of BIDS entity paths."""
    path, expected_valid_entities, expected_extra_entities = bids_example
    entities = parse_bids_entities(path)
    valid_entities, extra_entities = validate_bids_entities(entities)
    assert valid_entities == expected_valid_entities
    assert extra_entities == expected_extra_entities


@pytest.mark.parametrize(
    ("path", "msg"),
    [
        ("sub-A01_run-abc_bold.nii.gz", "type"),  # Invalid run type
        ("sub-A01_part-phasee_bold.nii.gz", "allowed"),  # Not in allowed values, typo
    ],
)
def test_validate_warns(path: str, msg: str, caplog: pytest.LogCaptureFixture):
    """Ensure validation emits warnings for invalid entity values."""
    entities = parse_bids_entities(path)
    with caplog.at_level(logging.WARNING):
        validate_bids_entities(entities)
    assert msg in caplog.text


@pytest.mark.parametrize(
    "path",
    [
        "sub-A01/func/sub-A01_run-1_bold.nii.gz",
        "sub-A01/ses-1/func/sub-A01_ses-1_run-1_bold.nii.gz",
        "tpl-MNI152NLin2009aAsym/anat/tpl-MNI152NLin2009aAsym_T1w.nii.gz",
        "tpl-MNI152NLin2009aAsym/anat/tpl-MNI152NLin2009aAsym_run-2_T1w.nii.gz",
    ],
)
def test_format_bids_path(path: str):
    """Round-trip a BIDS path through parse → validate → format → parse."""
    entities = parse_bids_entities(path)
    valid_entities, _ = validate_bids_entities(entities)
    path2 = format_bids_path(valid_entities)
    assert path == str(path2)
    assert parse_bids_entities(path2) == entities


@pytest.mark.parametrize(
    ("path", "datatype"),
    [
        ("sub-A01/data/sub-A01/dwi/sub-A01_dwi.nii.gz", "dwi"),
        ("sub-A01/data/sub-A01/ses-1/dwi/sub-A01_ses-1_dwi.nii.gz", "dwi"),
        ("sub-A01/data/sub-A01/ses-1/sub-A01_ses-1_scans.tsv", None),
        ("sub-A01/meg/sub-A01_ses-1/sub-A01_ses-1_meg.fif", "meg"),
    ],
)
def test_parse_datatype_from_closest_entity_dir(path: str, datatype: str | None):
    """Entity-like directories above the dataset do not affect the datatype."""
    assert parse_bids_entities(path).get("datatype") == datatype


def test_get_root_entity_types_contains_subject(adapter: BIDSSchemaAdapter):
    """Subject is always a root entity."""
    roots = get_root_entity_types(adapter)
    assert "sub" in roots


def test_get_root_entity_types_contains_template(adapter: BIDSSchemaAdapter):
    """Template is a root entity in the default (with derivatives) schema."""
    roots = get_root_entity_types(adapter)
    assert "tpl" in roots


def test_get_file_entity_prefixes_excludes_directory_and_special(
    adapter: BIDSSchemaAdapter,
):
    """File entity prefixes should not include sub, ses, tpl, or special names."""
    prefixes = get_file_entity_prefixes(adapter)
    for excluded in ("sub", "ses", "tpl", "datatype", "suffix", "ext"):
        assert excluded not in prefixes


def test_get_file_entity_prefixes_contains_filename_entities(
    adapter: BIDSSchemaAdapter,
):
    """Common filename entities should be present."""
    prefixes = get_file_entity_prefixes(adapter)
    for expected in ("run", "task", "acq", "echo", "part", "space"):
        assert expected in prefixes
