import json
from datetime import datetime, timedelta, timezone

import pytest

from sgc_mrmega.manifest import (FILE_KEYS, SCHEMA_VERSION, ManifestError, build_manifest, make_test_id,
                                 parse_s3_uri, validate_manifest)
from sgc_mrmega.options import OptionsError, options_to_dict, parse_options

CREATED = datetime(2026, 12, 1, 9, 5, 7)


def _file(i, **overrides):
    f = {"file_id": f"f{i}", "dataset": "UKB", "cohort": f"cohort{i}", "ancestry": "EUR",
         "cases": 100 + i, "controls": 1000 + i, "munge_s3_key": f"munge/f{i}/standardised.tsv.gz",
         "munge_maf_min": 0.01, "munge_info_min": 0.4, "munge_n_out": 5000 + i}
    return {**f, **overrides}


def _build(files=None, options=None, **overrides):
    if files is None:
        files = [_file(i) for i in range(6)]
    kwargs = {"test_id": "PSOR-20261201T090507-a1b2", "phenotype": "PSOR", "bucket": "reg-bucket",
              "source_db": "qa", "created_by": "dhite", "git_sha": "8cf5bb6", "created_at": CREATED,
              "options": parse_options(options or {}), "files": files, "skipped": []}
    return build_manifest(**{**kwargs, **overrides})


def test_make_test_id():
    assert make_test_id("PSOR", datetime(2026, 12, 1, 9, 5, 7), "a1b2") == "PSOR-20261201T090507-a1b2"
    assert make_test_id("T2D_EUR", datetime(2026, 1, 2, 3, 4, 5), "0f9e") == "T2D_EUR-20260102T030405-0f9e"
    for bad_suffix in ("XYZ1", "A1B2", "a1b", "a1b2c", "", "a1b2\n"):
        with pytest.raises(ManifestError, match="suffix"):
            make_test_id("PSOR", CREATED, bad_suffix)
    for bad_phenotype in ("psor/x", "psor", "", "PSOR X", "PSOR\n", "P-SOR"):
        with pytest.raises(ManifestError, match="phenotype"):
            make_test_id(bad_phenotype, CREATED, "a1b2")


def test_build_validate_round_trip():
    skipped = [{"file_id": "f9", "reason": "no munged output"}]
    files = [_file(i) for i in range(7)]
    opts = parse_options({"pc": 4, "input_mode": "or", "gc": True, "threshold": 0.5, "filters": ["INFO>0.4"]})
    manifest = _build(files=files, options={"pc": 4, "input_mode": "or", "gc": True, "threshold": 0.5,
                                            "filters": ["INFO>0.4"]}, skipped=skipped)
    assert manifest["schema_version"] == SCHEMA_VERSION == 1
    assert {k: manifest[k] for k in ("test_id", "phenotype", "bucket", "source_db", "created_by", "git_sha")} == {
        "test_id": "PSOR-20261201T090507-a1b2", "phenotype": "PSOR", "bucket": "reg-bucket",
        "source_db": "qa", "created_by": "dhite", "git_sha": "8cf5bb6"}
    assert manifest["options"] == options_to_dict(opts)
    assert manifest["skipped"] == skipped
    loaded = json.loads(json.dumps(manifest))
    got_opts, got_files = validate_manifest(loaded)
    assert got_opts == opts
    assert got_files == files


def test_created_at_is_iso_8601_utc():
    assert _build()["created_at"] == "2026-12-01T09:05:07+00:00"
    assert _build(created_at=datetime(2026, 12, 1, 9, 5, 7, tzinfo=timezone.utc))["created_at"] == \
        "2026-12-01T09:05:07+00:00"
    est = timezone(timedelta(hours=-5))
    assert _build(created_at=datetime(2026, 12, 1, 4, 5, 7, tzinfo=est))["created_at"] == "2026-12-01T09:05:07+00:00"
    assert _build(created_at=datetime(2026, 12, 1, 9, 5, 7, 123456))["created_at"] == "2026-12-01T09:05:07+00:00"


def test_build_keeps_only_file_keys():
    files = [{**_file(i), "local_path": "/tmp/x", "extra": 1} for i in range(6)]
    manifest = _build(files=files)
    assert all(tuple(f) == FILE_KEYS for f in manifest["files"])
    assert manifest["files"] == [_file(i) for i in range(6)]
    assert files[0]["extra"] == 1  # the caller's dicts are not modified


def test_rejects_too_few_files():
    with pytest.raises(ManifestError, match="6"):
        _build(files=[_file(i) for i in range(5)])
    with pytest.raises(ManifestError, match="7"):
        _build(files=[_file(i) for i in range(6)], options={"pc": 4})
    assert len(_build(files=[_file(i) for i in range(6)], options={"min_files": 6})["files"]) == 6


def test_rejects_mixed_munge_thresholds():
    for key, other in (("munge_maf_min", 0.05), ("munge_info_min", 0.8)):
        files = [_file(i) for i in range(6)]
        files[3][key] = other
        with pytest.raises(ManifestError, match=key):
            _build(files=files)
    for key in ("munge_maf_min", "munge_info_min"):
        for bad in (None, "0.01", True):
            files = [_file(i) for i in range(6)]
            files[2][key] = bad
            with pytest.raises(ManifestError, match=key):
                _build(files=files)
    # float noise from a JSON round trip is not a mismatch
    files = [_file(i) for i in range(6)]
    files[1]["munge_maf_min"] = 0.01 * (1 + 1e-12)
    assert len(_build(files=files)["files"]) == 6


def test_rejects_duplicate_file_id():
    files = [_file(i) for i in range(6)]
    files[4]["file_id"] = "f1"
    with pytest.raises(ManifestError, match="f1"):
        _build(files=files)


def test_rejects_missing_file_key():
    for key in FILE_KEYS:
        files = [_file(i) for i in range(6)]
        del files[2][key]
        with pytest.raises(ManifestError, match=key):
            _build(files=files)
    for bad in ("", None):
        files = [_file(i) for i in range(6)]
        files[2]["munge_s3_key"] = bad
        with pytest.raises(ManifestError, match="munge_s3_key"):
            _build(files=files)


def test_none_cases_controls_allowed():
    files = [_file(i, cases=None, controls=None) for i in range(6)]
    manifest = _build(files=files)
    _, got = validate_manifest(json.loads(json.dumps(manifest)))
    assert all(f["cases"] is None and f["controls"] is None for f in got)


def test_invalid_options_become_manifest_error():
    manifest = _build()
    manifest["options"] = {**manifest["options"], "pc": 0}
    with pytest.raises(ManifestError, match="pc") as excinfo:
        validate_manifest(manifest)
    assert isinstance(excinfo.value.__cause__, OptionsError)
    manifest["options"] = ["pc", 3]
    with pytest.raises(ManifestError, match="options"):
        validate_manifest(manifest)


def test_rejects_bad_schema_version_and_files_shape():
    manifest = _build()
    for bad in (2, 0, "1", None):
        with pytest.raises(ManifestError, match="schema_version"):
            validate_manifest({**manifest, "schema_version": bad})
    with pytest.raises(ManifestError, match="schema_version"):
        validate_manifest({k: v for k, v in manifest.items() if k != "schema_version"})
    for bad in ([], None, "f0", {"f0": _file(0)}, [_file(0), "f1"]):
        with pytest.raises(ManifestError, match="files"):
            validate_manifest({**manifest, "files": bad})


def test_parse_s3_uri():
    assert parse_s3_uri("s3://b/sgc/x.json") == ("b", "sgc/x.json")
    assert parse_s3_uri("s3://b/x") == ("b", "x")
    for bad in ("https://b/x", "s3:///x", "s3://b", "s3://b/", "b/x", ""):
        with pytest.raises(ManifestError, match="s3"):
            parse_s3_uri(bad)
