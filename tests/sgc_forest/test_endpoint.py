"""GET /sgc/forest and the S3 adapter behind it.

The route is called directly (the pattern in tests/sgc_ma/test_ma_endpoints.py), with every
argument passed, since FastAPI's Query(...) defaults are not resolved on a direct call. `lookup`
and `s3_forest_io` are monkeypatched there. The adapter tests patch `boto3.client` (the module's
single client factory) with a MagicMock s3 client, so nothing touches AWS.
"""
import asyncio
import json
import logging
import os
import tempfile
import threading
from io import BytesIO
from pathlib import Path
from unittest.mock import MagicMock

import pytest
from botocore.exceptions import ClientError
from fastapi import HTTPException

from dataregistry.api import s3, sgc, sgc_forest, sgc_ma_results, sgc_munge_results
from dataregistry.api.model import User
from sgc_ma import indexed
from sgc_metal.pos_index import POS_COLUMNS


def make_user(permissions=("sgc-review-data",)) -> User:
    return User(user_name="reviewer", first_name=None, last_name=None, email=None, avatar=None, is_active=True,
                roles=[], groups=None, permissions=None if permissions is None else list(permissions),
                is_internal=True, api_token=None, id=1)


RESULT = {
    "variant": {"chrom": "6", "pos": 31274954, "ref": "T", "alt": "A", "marker": "6:31274954:T:A",
                "effect_allele": "A"},
    "groups": [{"run": {"id": "r1", "phenotype": "PSOR", "ancestry": "EUR", "sex": "All", "label": "PSOR EUR All",
                        "created_at": None},
                "pooled": None, "cohorts": []}],
    "warnings": []}
AMBIGUOUS = {
    "variant": {"chrom": "6", "pos": 100, "ref": None, "alt": None, "marker": None, "effect_allele": None},
    "markers": ["6:100:A:C", "6:100:A:G"], "groups": [], "warnings": []}
IO = object()          # stands in for the ForestIO that s3_forest_io builds


class Calls:
    def __init__(self):
        self.lookups, self.ios, self.threads, self.io_threads = [], [], [], []


@pytest.fixture
def calls(monkeypatch):
    c = Calls()

    def fake_lookup(**kw):
        c.lookups.append(kw)
        c.threads.append(threading.get_ident())
        return c.result

    def fake_io(engine, bucket):
        c.ios.append((engine, bucket))
        c.io_threads.append(threading.get_ident())
        return IO

    c.result = RESULT
    monkeypatch.setattr(sgc_forest, "lookup", fake_lookup)
    monkeypatch.setattr(sgc_forest, "s3_forest_io", fake_io)
    return c


def call(**over):
    kw = dict(variant="6:31274954:T:A", run_id=["r1"], file_id=None, cohorts=True, format="json", user=make_user())
    kw.update(over)
    return asyncio.run(sgc.get_sgc_forest(**kw))


# ---- the route -----------------------------------------------------------------------------------

@pytest.mark.parametrize("permissions", [["sgc-review-ma"], [], None])
def test_forest_requires_review_data(calls, permissions):
    with pytest.raises(HTTPException) as ei:
        call(user=make_user(permissions))
    assert ei.value.status_code == 403
    assert ei.value.detail == "You need sgc-review-data permission to view forest-plot data"
    assert calls.lookups == [] and calls.ios == []


def test_forest_json_passthrough(calls):
    assert call() == RESULT
    (kw,) = calls.lookups
    assert kw == {"variant_text": "6:31274954:T:A", "run_ids": ["r1"], "file_ids": None, "cohorts": True, "io": IO}
    assert calls.ios == [(sgc.engine, sgc.QC_PLOTS_BUCKET)]


def test_forest_passes_the_query_through_to_lookup(calls):
    call(variant="chr6:100", run_id=["r1", "r2"], file_id=["f" * 32], cohorts=False)
    (kw,) = calls.lookups
    assert kw["variant_text"] == "chr6:100" and kw["run_ids"] == ["r1", "r2"]
    assert kw["file_ids"] == ["f" * 32] and kw["cohorts"] is False


def test_forest_lookup_runs_off_the_event_loop(calls):
    call()
    assert calls.threads and calls.threads[0] != threading.get_ident()


def test_forest_builds_its_io_on_the_event_loop_thread_not_in_a_worker(calls):
    call()
    assert calls.io_threads == [threading.get_ident()]                     # asyncio.run drives the loop from this thread
    assert calls.threads and calls.threads[0] != calls.io_threads[0]       # and the lookup ran elsewhere
    assert calls.lookups[0]["io"] is IO


def test_forest_tsv_response(calls):
    resp = call(format="tsv")
    assert resp.media_type == "text/tab-separated-values"
    assert resp.headers["content-type"].startswith("text/tab-separated-values")
    assert 'filename="forest_PSOR_6_31274954_T_A.tsv"' in resp.headers["content-disposition"]
    assert resp.headers["content-disposition"].startswith("attachment;")
    assert resp.body.decode().startswith("row_type\t")
    assert resp.body.decode() == sgc_forest.to_tsv(RESULT)


def test_forest_json_with_markers_is_passed_through(calls):
    calls.result = AMBIGUOUS
    assert call() == AMBIGUOUS


@pytest.mark.parametrize("status, detail", [(422, "x"), (404, "no meta-analysis has variant 6:1:A:C"), (503, "try again")])
def test_forest_error_maps_to_http(monkeypatch, calls, status, detail):
    def boom(**kw):
        raise sgc_forest.ForestError(status, detail)
    monkeypatch.setattr(sgc_forest, "lookup", boom)
    with pytest.raises(HTTPException) as ei:
        call()
    assert ei.value.status_code == status and ei.value.detail == detail


def test_forest_other_errors_propagate(monkeypatch, calls):
    def boom(**kw):
        raise RuntimeError("db down")
    monkeypatch.setattr(sgc_forest, "lookup", boom)
    with pytest.raises(RuntimeError, match="db down"):
        call()


@pytest.mark.parametrize("fmt", ["csv", "", "JSON", "xml"])
def test_forest_bad_format_422(calls, fmt):
    with pytest.raises(HTTPException) as ei:
        call(format=fmt)
    assert ei.value.status_code == 422
    assert calls.lookups == [] and calls.ios == []                         # rejected before any IO


def test_forest_tsv_ambiguous_422(calls):
    calls.result = AMBIGUOUS
    with pytest.raises(HTTPException) as ei:
        call(format="tsv")
    assert ei.value.status_code == 422
    assert ei.value.detail == "several variants at this position: 6:100:A:C, 6:100:A:G; add ref:alt"


# ---- the route over HTTP (query-string parsing, response encoding) --------------------------------

@pytest.fixture
def http(api_client, calls):
    from dataregistry.server import app
    app.dependency_overrides[sgc.get_sgc_user] = lambda: make_user()
    yield api_client
    app.dependency_overrides.pop(sgc.get_sgc_user, None)


def test_forest_http_repeated_query_params_and_json(http, calls):
    r = http.get("/api/sgc/forest", params=[("variant", "6:31274954:T:A"), ("run_id", "r1"), ("run_id", "r2"),
                                        ("file_id", "f1"), ("file_id", "f2"), ("cohorts", "false")])
    assert r.status_code == 200 and r.json() == RESULT
    (kw,) = calls.lookups
    assert kw["run_ids"] == ["r1", "r2"] and kw["file_ids"] == ["f1", "f2"] and kw["cohorts"] is False


def test_forest_http_defaults_and_validation(http, calls):
    assert http.get("/api/sgc/forest", params={"variant": "6:1", "run_id": "r1"}).status_code == 200
    (kw,) = calls.lookups
    assert kw["file_ids"] is None and kw["cohorts"] is True
    assert http.get("/api/sgc/forest", params={"variant": "6:1"}).status_code == 422          # run_id is required
    assert http.get("/api/sgc/forest", params={"run_id": "r1"}).status_code == 422            # so is variant
    assert http.get("/api/sgc/forest", params={"variant": "6:1", "run_id": "r1", "format": "csv"}).status_code == 422


def test_forest_http_tsv_download(http, calls):
    r = http.get("/api/sgc/forest", params={"variant": "6:31274954:T:A", "run_id": "r1", "format": "tsv"})
    assert r.status_code == 200
    assert r.headers["content-type"].startswith("text/tab-separated-values")
    assert r.headers["content-disposition"] == 'attachment; filename="forest_PSOR_6_31274954_T_A.tsv"'
    assert r.text.startswith("row_type\t")


# ---- s3_forest_io --------------------------------------------------------------------------------

BUCKET = "test-bucket"
KEY = "munge/f1/standardised.tsv.gz"
PRESIGNED = ("https://test-bucket.s3.amazonaws.com/munge/f1/standardised.tsv.gz?X-Amz-Algorithm=AWS4-HMAC-SHA256"
             "&X-Amz-Credential=AKIAEXAMPLE%2F20261207%2Fus-east-1%2Fs3%2Faws4_request"
             "&X-Amz-Security-Token=SECRETSESSIONTOKEN&X-Amz-Signature=0123abcd")


def client_error(code, op="HeadObject"):
    return ClientError({"Error": {"Code": code, "Message": code}}, op)


def tbi_body(content=b"tbi"):
    """What get_object answers for "<key>.tbi" (any other key gets an empty body)."""
    return lambda Bucket, Key: {"Body": BytesIO(content if Key.endswith(".tbi") else b"")}


@pytest.fixture
def s3_client(monkeypatch):
    """boto3.client patched to hand out one MagicMock s3 client (every call is recorded on `factory`)."""
    client = MagicMock()
    client.generate_presigned_url.return_value = "https://signed.example/data.gz?sig=1"
    factory = MagicMock(return_value=client)
    monkeypatch.setattr(sgc_forest.boto3, "client", factory)
    client.factory = factory
    return client


@pytest.fixture
def tmpdirs(monkeypatch):
    """Every private temp dir `fetch` creates, recorded as it is made (the dirs themselves are real)."""
    made = []
    real_mkdtemp = tempfile.mkdtemp

    def mkdtemp(*a, **k):
        made.append(real_mkdtemp(*a, **k))
        return made[-1]
    monkeypatch.setattr(sgc_forest.tempfile, "mkdtemp", mkdtemp)
    return made


def make_io(engine=None):
    return sgc_forest.s3_forest_io(engine or MagicMock(), BUCKET)


def test_s3_io_makes_one_client_per_call_and_not_per_read(s3_client):
    io = make_io()
    assert s3_client.factory.call_count == 1
    assert s3_client.factory.call_args.args == ("s3",)
    assert s3_client.factory.call_args.kwargs["region_name"] == s3.S3_REGION
    s3_client.get_object.return_value = {"Body": BytesIO(b"{}")}
    io.read_json("a")
    s3_client.get_object.side_effect = client_error("404")
    io.fetch(KEY, "6", 1, 1)
    io.fetch(KEY, "6", 1, 1)
    assert s3_client.factory.call_count == 1


def test_s3_io_client_has_bounded_timeouts_and_retries(s3_client):
    make_io()
    config = s3_client.factory.call_args.kwargs["config"]
    assert (config.connect_timeout, config.read_timeout) == (5, 15)
    assert config.retries == {"max_attempts": 2}


def test_s3_io_read_json(s3_client):
    s3_client.get_object.return_value = {"Body": BytesIO(b'{"per_cohort": [{"file_id": "f1"}]}')}
    assert make_io().read_json("sgc/r1/summary.json") == {"per_cohort": [{"file_id": "f1"}]}
    s3_client.get_object.assert_called_once_with(Bucket=BUCKET, Key="sgc/r1/summary.json")


def test_s3_io_read_json_errors_propagate(s3_client):
    s3_client.get_object.side_effect = client_error("NoSuchKey", "GetObject")
    with pytest.raises(ClientError):
        make_io().read_json("sgc/r1/summary.json")


def test_s3_io_get_run_and_get_munge_rows_use_the_engine(monkeypatch, s3_client):
    eng = object()
    monkeypatch.setattr(sgc_ma_results, "get_sgc_ma_run", lambda e, rid: ("run", e, rid))
    monkeypatch.setattr(sgc_munge_results, "get_sgc_munge_results_for_files", lambda e, ids: ("munge", e, ids))
    io = make_io(eng)
    assert io.get_run("r1") == ("run", eng, "r1")
    assert io.get_munge_rows(["f1", "f2"]) == ("munge", eng, ["f1", "f2"])


@pytest.mark.parametrize("code", ["404", "NoSuchKey", "NotFound"])
def test_s3_io_fetch_missing_tbi_returns_none(monkeypatch, s3_client, tmpdirs, code):
    s3_client.get_object.side_effect = client_error(code)
    monkeypatch.setattr(indexed, "fetch_region", lambda *a, **k: pytest.fail("must not read without an index"))
    assert make_io().fetch(KEY, "6", 100, 100) is None
    s3_client.get_object.assert_called_once_with(Bucket=BUCKET, Key=KEY + ".tbi")
    s3_client.generate_presigned_url.assert_not_called()
    (tmpdir,) = tmpdirs
    assert not os.path.exists(tmpdir)


def test_s3_io_fetch_other_download_errors_propagate_and_clean_up(s3_client, tmpdirs):
    s3_client.get_object.side_effect = client_error("AccessDenied")
    with pytest.raises(ClientError):
        make_io().fetch(KEY, "6", 100, 100)
    (tmpdir,) = tmpdirs
    assert not os.path.exists(tmpdir)


def test_s3_io_fetch_never_passes_index_url(monkeypatch, s3_client):
    seen = {}
    s3_client.get_object.side_effect = tbi_body(b"tbi-bytes")

    def fake_fetch_region(data_uri, index_path, chrom, start, end):
        seen.update(data_uri=data_uri, index_path=index_path, args=(chrom, start, end),
                    exists=os.path.isfile(index_path), is_dir_private=os.path.isdir(os.path.dirname(index_path)),
                    index_bytes=Path(index_path).read_bytes())
        return [["x", "y"]]
    monkeypatch.setattr(indexed, "fetch_region", fake_fetch_region)

    assert make_io().fetch(KEY, "6", 100, 120) == [["x", "y"]]
    index_path = seen["index_path"]
    assert not index_path.startswith(("http:", "https:", "s3:"))
    assert os.path.isabs(index_path) and seen["exists"] and seen["is_dir_private"]
    assert seen["index_bytes"] == b"tbi-bytes"                              # the streamed index body
    assert seen["data_uri"] == "https://signed.example/data.gz?sig=1"       # the data is read through the URL
    assert seen["args"] == ("6", 100, 120)
    s3_client.get_object.assert_called_once_with(Bucket=BUCKET, Key=KEY + ".tbi")
    s3_client.download_file.assert_not_called()
    s3_client.generate_presigned_url.assert_called_once_with(
        "get_object", Params={"Bucket": BUCKET, "Key": KEY}, ExpiresIn=300)
    assert not os.path.exists(os.path.dirname(index_path))                  # the temp dir is gone


def test_s3_io_fetch_cleans_up_when_the_read_fails(monkeypatch, s3_client, tmpdirs):
    s3_client.get_object.side_effect = tbi_body(b"")

    def boom(data_uri, index_path, chrom, start, end):
        raise OSError("connection reset")
    monkeypatch.setattr(indexed, "fetch_region", boom)
    with pytest.raises(RuntimeError, match="could not read"):
        make_io().fetch(KEY, "6", 1, 1)
    (tmpdir,) = tmpdirs
    assert not os.path.exists(tmpdir)


def test_s3_io_fetch_uses_a_private_dir_per_call(monkeypatch, s3_client):
    dirs = []
    s3_client.get_object.side_effect = tbi_body(b"")
    monkeypatch.setattr(indexed, "fetch_region",
                        lambda data_uri, index_path, *a: dirs.append(os.path.dirname(index_path)) or [])
    io = make_io()
    io.fetch(KEY, "6", 1, 1)
    io.fetch(KEY, "6", 1, 1)
    assert len(dirs) == 2 and dirs[0] != dirs[1]


def test_s3_io_fetch_reads_rows_through_a_real_index(tmp_path, s3_client):
    """The local index is used with real pysam; the presigned 'URL' here is the local data path."""
    plain = tmp_path / "d.tsv"
    plain.write_text("h1\tChromosome\tPosition\n" + "a\t6\t100\nb\t6\t200\nc\t7\t5\n")
    gz = tmp_path / "d.tsv.gz"
    indexed.bgzip_and_index(str(plain), str(gz), seq_col=2, pos_col=3)
    s3_client.get_object.side_effect = tbi_body(Path(str(gz) + ".tbi").read_bytes())
    s3_client.generate_presigned_url.return_value = str(gz)
    io = make_io()
    assert io.fetch(KEY, "6", 200, 200) == [["b", "6", "200"]]
    assert io.fetch(KEY, "X", 1, 10) == []                                  # a contig the index lacks


# ---- a failed read must not leak its presigned URL ------------------------------------------------

def _pooled_row():
    values = {"Chromosome": "6", "Position": "100", "MarkerName": "6:100:A:T", "Allele1": "t", "Allele2": "a",
              "Freq1": "0.3", "FreqSE": "0.01", "MinFreq": "0.2", "MaxFreq": "0.4", "Effect": "0.1",
              "StdErr": "0.04", "P-value": "1e-08", "Direction": "+", "HetISq": "0", "HetChiSq": "0.5",
              "HetDf": "0", "HetPVal": "1", "Ncases": "300", "Ncontrols": "900"}
    return [values[c] for c in POS_COLUMNS]


def failing_read(monkeypatch, s3_client):
    """The way pysam fails on a presigned URL it cannot open: its message names the URL, query and all."""
    s3_client.generate_presigned_url.return_value = PRESIGNED
    s3_client.get_object.side_effect = tbi_body(b"")

    def cannot_open(data_uri, index_path, chrom, start, end):
        raise OSError(f"could not open file `{data_uri}`")
    monkeypatch.setattr(indexed, "fetch_region", cannot_open)


def test_s3_io_fetch_failure_names_the_key_not_the_url(monkeypatch, s3_client):
    failing_read(monkeypatch, s3_client)
    with pytest.raises(RuntimeError) as ei:
        make_io().fetch(KEY, "6", 100, 100)
    assert str(ei.value) == f"could not read {KEY}"
    assert ei.value.__cause__ is None and ei.value.__suppress_context__       # `from None`: the OSError is not chained


def test_s3_io_fetch_failure_is_logged_without_the_query_string(monkeypatch, s3_client, caplog):
    monkeypatch.setattr(sgc_forest.logger, "disabled", False)    # migrations/env.py's fileConfig() disables existing loggers
    failing_read(monkeypatch, s3_client)
    with caplog.at_level(logging.WARNING, logger=sgc_forest.logger.name):
        with pytest.raises(RuntimeError):
            make_io().fetch(KEY, "6", 100, 100)
    (record,) = [r for r in caplog.records if r.name == sgc_forest.logger.name]
    assert record.levelno == logging.WARNING and record.exc_info is None       # a traceback would carry the URL
    text = record.getMessage()
    assert KEY in text and "OSError" in text and "could not open file" in text
    assert "https://test-bucket.s3.amazonaws.com/munge/f1/standardised.tsv.gz" in text
    for leak in ("X-Amz", "SECRETSESSIONTOKEN", "AKIAEXAMPLE", "?"):
        assert leak not in caplog.text


def test_failed_cohort_read_warning_has_no_presigned_url_in_json_or_tsv(monkeypatch, s3_client):
    failing_read(monkeypatch, s3_client)
    real = make_io()
    io = sgc_forest.ForestIO(
        get_run=lambda rid: {"id": rid, "status": "SUCCEEDED", "meta_s3_key": "sgc/r1/metal.tbl.gz",
                             "summary_json_s3_key": "sgc/r1/summary.json", "phenotype": "PSOR", "ancestry": "EUR",
                             "sex": "All", "label": "PSOR EUR All", "created_at": None},
        get_munge_rows=lambda ids: {i: {"status": "SUCCEEDED", "standardised_s3_key": KEY, "updated_at": None}
                                    for i in ids},
        read_json=lambda key: {"forest_index": "metal.pos.tsv.gz",
                               "per_cohort": [{"file_id": "f1", "dataset": "D1", "cohort": "C1", "ancestry": "EUR",
                                               "sex": "All", "cases": 100, "controls": 200}]},
        # the pooled read is canned; the cohort read goes through the real adapter, which fails
        fetch=lambda key, chrom, start, end: ([_pooled_row()] if key.endswith("metal.pos.tsv.gz")
                                              else real.fetch(key, chrom, start, end)))
    result = sgc_forest.lookup(variant_text="6:100:A:T", run_ids=["r1"], file_ids=None, cohorts=True, io=io)

    (row,) = result["groups"][0]["cohorts"]
    assert row["status"] == "error" and row["warnings"] == [f"could not read {KEY}"]
    assert result["groups"][0]["pooled"] is not None                          # the rest of the answer stands
    for text in (json.dumps(result), sgc_forest.to_tsv(result)):
        assert "X-Amz" not in text and "?" not in text and "SECRETSESSIONTOKEN" not in text
    assert f"could not read {KEY}" in sgc_forest.to_tsv(result)
