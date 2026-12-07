"""scripts/sgc/index_existing_outputs.py: the one-off QA conversion to indexed munge/METAL outputs.

The script is loaded by path (scripts/ is in pytest's norecursedirs and is not a package), the way
tests/sgc_metal/test_compare_ma_runs.py loads compare_ma_runs. Nothing here touches AWS or a database:
the engine factory, the two queries and boto3 are replaced, and S3 is a MagicMock client served from a
dict. conftest.py puts DATA_REGISTRY_DB_CONNECTION in the environment, so every test that gets past the
guard removes it first.
"""
import gzip
import hashlib
import importlib.util
import json
import os
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from botocore.exceptions import ClientError
from click.testing import CliRunner

from sgc_ma import indexed
from sgc_metal.tbl import TBL_COLUMNS
from sgc_munge.columns import OUTPUT_COLUMNS
from tests.sgc_metal.fixtures import write_munged

_PATH = Path(__file__).resolve().parents[2] / "scripts" / "sgc" / "index_existing_outputs.py"


def _load():
    spec = importlib.util.spec_from_file_location("index_existing_outputs", _PATH)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


MOD = _load()

QA_BUCKET, QA_DB = "dig-data-registry-qa", "dataregistry_qa"
BASE_ARGS = ["--bucket", QA_BUCKET, "--db-name", QA_DB]

# (chrom, pos, tag): grouped by contig, positions shuffled, two rows at one position (tags d, b)
MUNGED = [("1", 300, "a"), ("1", 100, "d"), ("1", 200, "c"), ("1", 100, "b"),
          ("2", 50, "e"), ("2", 10, "f"), ("X", 5, "g")]
SORTED_MUNGED_IDS = ["1:100:d", "1:100:b", "1:200:c", "1:300:a", "2:10:f", "2:50:e", "X:5:g"]


def _munged_rows(spec=MUNGED):
    return [{"SNP_ID": f"{c}:{p}:{t}", "Chromosome": c, "Position": p, "RSID": f"rs{p}"} for c, p, t in spec]


def _read_gz(path):
    with gzip.open(path, "rt", newline="\n") as fh:
        return fh.read().splitlines()


def _oracle_md5(path):
    """md5 of `zcat | tail -n +2 | LC_ALL=C sort`, computed without a subprocess."""
    with gzip.open(path, "rb") as fh:
        lines = fh.read().split(b"\n")[1:]
    if lines and lines[-1] == b"":
        lines.pop()
    return hashlib.md5(b"".join(line + b"\n" for line in sorted(lines))).hexdigest()


# ---------------------------------------------------------------------------------------------
# reindex_munged / sorted_content_md5
# ---------------------------------------------------------------------------------------------

def test_reindex_munged_sorts_and_keeps_content(tmp_path):
    src = write_munged(str(tmp_path / "src.tsv.gz"), _munged_rows())
    data, tbi = MOD.reindex_munged(src, str(tmp_path / "out"))

    assert data == str(tmp_path / "out" / "standardised.tsv.gz") and tbi == data + ".tbi"
    assert sorted(os.listdir(tmp_path / "out")) == ["standardised.tsv.gz", "standardised.tsv.gz.tbi"]
    before, after = _read_gz(src), _read_gz(data)
    assert after[0] == before[0] == "\t".join(OUTPUT_COLUMNS)          # header byte-identical
    assert [line.split("\t")[0] for line in after[1:]] == SORTED_MUNGED_IDS  # stable within a position
    assert sorted(after[1:]) == sorted(before[1:])                      # same rows, nothing else
    assert MOD.sorted_content_md5(src) == MOD.sorted_content_md5(data) == _oracle_md5(src)
    found = indexed.fetch_region(data, tbi, "2", 50, 50)
    assert [r[0] for r in found] == ["2:50:e"]
    assert [r[0] for r in indexed.fetch_region(data, tbi, "1", 100, 100)] == ["1:100:d", "1:100:b"]


# contigs interleaved (as sgc_munge 1.0 wrote them), positions shuffled; contig 3 has two rows at
# position 40 (tags b, i), and b comes first in the file
UNGROUPED = [("5", 90, "a"), ("3", 40, "b"), ("X", 7, "c"), ("3", 20, "d"), ("1", 500, "e"),
             ("5", 30, "f"), ("10", 8, "g"), ("2", 60, "h"), ("3", 40, "i")]
RANK_ORDER = ["1", "2", "3", "5", "10", "X"]


def test_reindex_munged_handles_ungrouped_input(tmp_path):
    src = write_munged(str(tmp_path / "src.tsv.gz"), _munged_rows(UNGROUPED))
    data, tbi = MOD.reindex_munged(src, str(tmp_path / "out"))

    before, after = _read_gz(src), _read_gz(data)
    assert after[0] == before[0] == "\t".join(OUTPUT_COLUMNS)          # header byte-identical
    rows = [line.split("\t") for line in after[1:]]
    assert len(rows) == len(UNGROUPED)
    contigs = [r[1] for r in rows]
    assert [c for i, c in enumerate(contigs) if i == 0 or c != contigs[i - 1]] == RANK_ORDER  # grouped, in rank order
    for contig in RANK_ORDER:
        positions = [int(r[2]) for r in rows if r[1] == contig]
        assert positions == sorted(positions)                           # non-decreasing within the contig
    ids = [r[0] for r in rows]
    assert ids.index("3:40:b") < ids.index("3:40:i")                    # equal positions keep file order
    assert sorted(after[1:]) == sorted(before[1:])                      # same rows, nothing else
    assert MOD.sorted_content_md5(src) == MOD.sorted_content_md5(data) == _oracle_md5(src)
    # a contig that was interleaved is found through the index
    assert [r[0] for r in indexed.fetch_region(data, tbi, "3", 40, 40)] == ["3:40:b", "3:40:i"]
    assert [r[0] for r in indexed.fetch_region(data, tbi, "5", 1, 1000)] == ["5:30:f", "5:90:a"]
    assert sorted(os.listdir(tmp_path / "out")) == ["standardised.tsv.gz", "standardised.tsv.gz.tbi"]


def test_reindex_munged_grouped_input_output_unchanged(tmp_path):
    # grouped, canonical contig order: the output is the old per-contig result, byte for byte
    spec = [("1", 300, "a"), ("1", 100, "d"), ("1", 200, "c"), ("1", 100, "b"), ("2", 50, "e"),
            ("2", 10, "f"), ("10", 7, "g"), ("10", 3, "h"), ("22", 9, "i"), ("X", 5, "j"), ("X", 5, "k")]
    src = write_munged(str(tmp_path / "src.tsv.gz"), _munged_rows(spec))
    data, _ = MOD.reindex_munged(src, str(tmp_path / "out"))

    with gzip.open(src, "rb") as fh:
        header, *lines = fh.read().splitlines(keepends=True)
    by_contig = {}                                                      # contigs in file order
    for line in lines:
        by_contig.setdefault(line.split(b"\t")[1], []).append(line)
    expected = header + b"".join(line for rows in by_contig.values()
                                 for line in sorted(rows, key=lambda r: int(r.split(b"\t")[2])))
    assert list(by_contig) == [b"1", b"2", b"10", b"22", b"X"]
    with gzip.open(data, "rb") as fh:
        assert fh.read() == expected


@pytest.mark.parametrize("fail", [False, True])
def test_reindex_munged_leaves_no_temp_files(tmp_path, monkeypatch, fail):
    src = write_munged(str(tmp_path / "src.tsv.gz"), _munged_rows(UNGROUPED))
    out = tmp_path / "out"
    if fail:
        monkeypatch.setattr(indexed, "bgzip_and_index", MagicMock(side_effect=RuntimeError("boom")))
        with pytest.raises(RuntimeError, match="boom"):
            MOD.reindex_munged(src, str(out))
        assert os.listdir(out) == []
    else:
        MOD.reindex_munged(src, str(out))
        assert sorted(os.listdir(out)) == ["standardised.tsv.gz", "standardised.tsv.gz.tbi"]


def test_reindex_munged_rejects_a_file_without_chromosome_and_position_columns(tmp_path):
    src = tmp_path / "src.tsv.gz"
    with gzip.open(src, "wt") as fh:
        fh.write("SNP_ID\tPosition\tChromosome\n1:5:a\t5\t1\n")
    with pytest.raises(ValueError, match="header"):
        MOD.reindex_munged(str(src), str(tmp_path / "out"))


def test_reindex_munged_rejects_a_short_row(tmp_path):
    src = tmp_path / "src.tsv.gz"
    with gzip.open(src, "wt") as fh:
        fh.write("\t".join(OUTPUT_COLUMNS) + "\n1:5:a\n")
    with pytest.raises(ValueError, match="line 2"):
        MOD.reindex_munged(str(src), str(tmp_path / "out"))


def test_reindex_munged_refuses_to_overwrite_its_source(tmp_path):
    src = write_munged(str(tmp_path / "standardised.tsv.gz"), _munged_rows())
    with pytest.raises(ValueError, match="source"):
        MOD.reindex_munged(src, str(tmp_path))
    assert _read_gz(src)[1].startswith("1:300:a")                      # untouched


def test_reindex_munged_adds_the_missing_final_newline(tmp_path):
    src = tmp_path / "src.tsv.gz"
    text = "\t".join(OUTPUT_COLUMNS) + "\n" + "\n".join(
        "\t".join(str(r.get(c, "NA")) for c in OUTPUT_COLUMNS) for r in _munged_rows([("1", 9, "a"), ("1", 2, "b")]))
    with gzip.open(src, "wt") as fh:
        fh.write(text)                                                  # no trailing newline
    data, tbi = MOD.reindex_munged(str(src), str(tmp_path / "out"))
    assert [line.split("\t")[0] for line in _read_gz(data)[1:]] == ["1:2:b", "1:9:a"]
    assert MOD.sorted_content_md5(str(src)) == MOD.sorted_content_md5(data)


def test_sorted_content_md5_ignores_header_and_row_order_but_sees_row_changes(tmp_path):
    rows = _munged_rows()
    a = write_munged(str(tmp_path / "a.tsv.gz"), rows)
    b = write_munged(str(tmp_path / "b.tsv.gz"), list(reversed(rows)))
    c = write_munged(str(tmp_path / "c.tsv.gz"), rows[:-1])
    d = write_munged(str(tmp_path / "d.tsv.gz"), [{**rows[0], "RSID": "rsX"}, *rows[1:]])
    assert MOD.sorted_content_md5(a) == MOD.sorted_content_md5(b) == _oracle_md5(a)
    assert MOD.sorted_content_md5(c) != MOD.sorted_content_md5(a)
    assert MOD.sorted_content_md5(d) != MOD.sorted_content_md5(a)
    h = tmp_path / "h.tsv.gz"
    with gzip.open(h, "wt") as fh:
        fh.write("another\theader\n" + "".join(line + "\n" for line in _read_gz(a)[1:]))
    assert MOD.sorted_content_md5(str(h)) == MOD.sorted_content_md5(a)


def test_sorted_content_md5_sorts_bytewise(tmp_path):
    # "a" (0x61) sorts after "B" (0x42) bytewise, but before it under en_US collation
    p = tmp_path / "x.tsv.gz"
    with gzip.open(p, "wt") as fh:
        fh.write("h\na\nB\n")
    assert MOD.sorted_content_md5(str(p)) == hashlib.md5(b"B\na\n").hexdigest()


def test_sorted_content_md5_fails_loudly_on_a_corrupt_gzip(tmp_path):
    p = tmp_path / "x.tsv.gz"
    p.write_bytes(b"this is not gzip")
    with pytest.raises(RuntimeError, match="gzip"):
        MOD.sorted_content_md5(str(p))


def test_sorted_content_md5_uses_the_given_scratch_dir(tmp_path, monkeypatch):
    seen = []
    real = MOD.subprocess.Popen

    def spy(cmd, *a, **kw):
        seen.append(list(cmd))
        return real(cmd, *a, **kw)

    monkeypatch.setattr(MOD.subprocess, "Popen", spy)
    src = write_munged(str(tmp_path / "a.tsv.gz"), _munged_rows())
    scratch = tmp_path / "scratch"
    scratch.mkdir()
    MOD.sorted_content_md5(src, tmp_dir=str(scratch))
    sort_cmd = next(c for c in seen if c[0] == "sort")
    assert sort_cmd[sort_cmd.index("-T") + 1] == str(scratch)
    assert all(isinstance(part, str) for c in seen for part in c)       # argument lists, no shell string


# ---------------------------------------------------------------------------------------------
# plan_actions / s3_exists
# ---------------------------------------------------------------------------------------------

def _munge_row(file_id, status="SUCCEEDED", key="sgc/munge/P/{}/standardised.tsv.gz"):
    return {"file_id": file_id, "status": status, "standardised_s3_key": key.format(file_id) if key else None}


def _run(run_id, status="SUCCEEDED", meta="sgc/ma/P/EUR/{}/metal.tbl.gz", summary="sgc/ma/P/EUR/{}/summary.json"):
    return {"id": run_id, "status": status, "meta_s3_key": meta.format(run_id) if meta else None,
            "summary_json_s3_key": summary.format(run_id) if summary else None}


def test_plan_skips_indexed_failed_and_pre_metal():
    munge_rows = [_munge_row("todo"), _munge_row("done"), _munge_row("failed", status="FAILED"),
                  _munge_row("running", status="RUNNING"), _munge_row("nokey", key=None)]
    ma_runs = [_run("todo"), _run("done"), _run("failed", status="FAILED"),
               _run("pending", status="PENDING"),
               _run("old", meta="sgc/ma/P/EUR/old/meta.tsv.gz"),         # predates METAL
               _run("nometa", meta=None)]
    present = {"sgc/munge/P/done/standardised.tsv.gz.tbi", "sgc/ma/P/EUR/done/metal.pos.tsv.gz.tbi"}
    asked = []

    def exists(key):
        asked.append(key)
        return key in present

    plan = MOD.plan_actions(munge_rows, ma_runs, exists)

    assert plan == [
        {"kind": "munge", "file_id": "todo", "key": "sgc/munge/P/todo/standardised.tsv.gz"},
        {"kind": "metal", "run_id": "todo", "meta_key": "sgc/ma/P/EUR/todo/metal.tbl.gz",
         "summary_key": "sgc/ma/P/EUR/todo/summary.json"}]
    assert "sgc/munge/P/todo/standardised.tsv.gz.tbi" in asked and "sgc/ma/P/EUR/todo/metal.pos.tsv.gz.tbi" in asked
    assert not any("failed" in k or "old" in k or "pending" in k or "nometa" in k for k in asked)  # no S3 for these


def test_plan_marker_is_the_tbi_so_an_interrupted_action_is_planned_again():
    # data (and for munge, the data key itself) uploaded but the .tbi, the last upload, never was
    present = {"sgc/munge/P/half/standardised.tsv.gz", "sgc/ma/P/EUR/half/metal.pos.tsv.gz"}
    plan = MOD.plan_actions([_munge_row("half")], [_run("half")], lambda key: key in present)
    assert [(a["kind"], a.get("file_id") or a["run_id"]) for a in plan] == [("munge", "half"), ("metal", "half")]


def test_plan_skips_and_reports_a_run_without_a_summary_key():
    skipped = []
    plan = MOD.plan_actions([], [_run("nosummary", summary=None), _run("ok")], lambda key: key == "never",
                            skipped)
    assert [a["run_id"] for a in plan] == ["ok"]
    assert skipped == ["skipped run nosummary: no summary_json_s3_key"]


def test_plan_makes_no_s3_call_for_a_run_without_a_summary_key():
    skipped = []
    plan = MOD.plan_actions([], [_run("nosummary", summary=None)],
                            lambda key: pytest.fail(f"unexpected S3 call for {key}"), skipped)
    assert plan == [] and len(skipped) == 1
    assert MOD.plan_actions([], [_run("nosummary", summary=None)], lambda key: False) == []   # skipped is optional


def test_plan_of_nothing_is_empty():
    assert MOD.plan_actions([], [], lambda key: pytest.fail("no S3 call expected")) == []


def _client_error(code):
    return ClientError({"Error": {"Code": code, "Message": "m"}}, "HeadObject")


@pytest.mark.parametrize("code", ["404", "NoSuchKey", "NotFound"])
def test_s3_exists_treats_missing_codes_as_false(code):
    s3 = MagicMock()
    s3.head_object.side_effect = _client_error(code)
    assert MOD.s3_exists(s3, QA_BUCKET)("k") is False
    s3.head_object.assert_called_once_with(Bucket=QA_BUCKET, Key="k")


def test_s3_exists_true_and_other_errors_propagate():
    s3 = MagicMock()
    assert MOD.s3_exists(s3, QA_BUCKET)("k") is True
    s3.head_object.side_effect = _client_error("403")
    with pytest.raises(ClientError):
        MOD.s3_exists(s3, QA_BUCKET)("k")


# ---------------------------------------------------------------------------------------------
# main(): harness
# ---------------------------------------------------------------------------------------------

class Harness:
    """Replaces the engine factory, the two queries and boto3; serves S3 from a dict."""

    def __init__(self, monkeypatch, objects=None, munge_rows=(), ma_runs=()):
        self.objects = dict(objects or {})
        self.events = []                      # ("download"|"upload", key) in call order
        self.uploads = {}                     # key -> (bytes, ExtraArgs)
        self.fail_once = {}                   # upload key -> exception raised (once) instead of storing it
        self.engines_built = []               # DATA_REGISTRY_DB_NAME at each build
        self.engine = SimpleNamespace(url=SimpleNamespace(database=QA_DB), dispose=MagicMock())
        self.munge_rows, self.ma_runs = list(munge_rows), list(ma_runs)
        self.s3 = MagicMock()
        self.s3.head_object.side_effect = self._head
        self.s3.download_file.side_effect = self._download
        self.s3.upload_file.side_effect = self._upload
        self.client = MagicMock(return_value=self.s3)
        harness = self

        class FakeDB:
            def get_engine(self):
                harness.engines_built.append(os.environ.get("DATA_REGISTRY_DB_NAME"))
                return harness.engine

        monkeypatch.delenv("DATA_REGISTRY_DB_CONNECTION", raising=False)
        monkeypatch.setenv("DATA_REGISTRY_DB_NAME", "sentinel")           # restored by monkeypatch
        monkeypatch.setattr(MOD, "DataRegistryReadWriteDB", FakeDB)
        monkeypatch.setattr(MOD, "boto3", SimpleNamespace(client=self.client))
        monkeypatch.setattr(MOD, "list_sgc_munge_results", lambda engine: self.munge_rows)
        monkeypatch.setattr(MOD, "get_sgc_ma_results", lambda engine: self.ma_runs)

    def _head(self, Bucket, Key):
        assert Bucket == QA_BUCKET
        if Key not in self.objects:
            raise _client_error("404")
        return {}

    def _download(self, Bucket, Key, Filename):
        assert Bucket == QA_BUCKET
        self.events.append(("download", Key))
        if Key not in self.objects:
            raise _client_error("404")
        Path(Filename).write_bytes(self.objects[Key])

    def _upload(self, Filename, Bucket, Key, ExtraArgs=None):
        assert Bucket == QA_BUCKET
        self.events.append(("upload", Key))
        if Key in self.fail_once:
            raise self.fail_once.pop(Key)
        body = Path(Filename).read_bytes()
        self.uploads[Key] = (body, ExtraArgs)
        self.objects[Key] = body

    @property
    def upload_order(self):
        return [key for kind, key in self.events if kind == "upload"]

    def invoke(self, *args):
        return CliRunner().invoke(MOD.main, [*BASE_ARGS, *args])


def _gz_bytes(path):
    return Path(path).read_bytes()


def _tbl_gz(path, markers):
    rows = [[m] + [f"{c}-{m}" for c in TBL_COLUMNS[1:]] for m in markers]
    with gzip.open(path, "wt") as fh:
        fh.write("\t".join(TBL_COLUMNS) + "\n" + "".join("\t".join(r) + "\n" for r in rows))
    return str(path)


MUNGE_KEY = "sgc/munge/PSOR/f1/standardised.tsv.gz"
MUNGE_JSON = "sgc/munge/PSOR/f1/munge.json"
PSOR_KEY = "sgc/munge/PSOR/{}/standardised.tsv.gz"
METAL_PREFIX = "sgc/ma/PSOR/EUR/r1"
POS_KEY = f"{METAL_PREFIX}/metal.pos.tsv.gz"
SUMMARY_KEY = f"{METAL_PREFIX}/summary.json"
METAL_MARKERS = ["2:5:A:G", "1:100:C:T", "X:3:G:A", "1:20:A:AT"]


@pytest.fixture
def qa(monkeypatch, tmp_path):
    """A QA bucket with one unindexed munge file, one already-indexed one, a failed one, and two METAL
    runs (one unindexed, one pre-METAL)."""
    src = write_munged(str(tmp_path / "src.tsv.gz"), _munged_rows())
    tbl = _tbl_gz(tmp_path / "metal.tbl.gz", METAL_MARKERS)
    summary = {"per_cohort": [{"dataset": "A", "used": True}], "n_variants": 4}
    munge_json = {"file_id": "f1", "n_out": 7, "engine": "sgc_munge 1.1"}
    objects = {
        MUNGE_KEY: _gz_bytes(src), MUNGE_JSON: json.dumps(munge_json).encode(),
        "sgc/munge/PSOR/f2/standardised.tsv.gz": b"already converted",
        "sgc/munge/PSOR/f2/standardised.tsv.gz.tbi": b"idx",
        f"{METAL_PREFIX}/metal.tbl.gz": _gz_bytes(tbl), SUMMARY_KEY: json.dumps(summary).encode(),
    }
    munge_rows = [_munge_row("f1", key=PSOR_KEY), _munge_row("f2", key=PSOR_KEY),
                  _munge_row("f3", status="FAILED", key=PSOR_KEY)]
    ma_runs = [{"id": "r1", "status": "SUCCEEDED", "meta_s3_key": f"{METAL_PREFIX}/metal.tbl.gz",
                "summary_json_s3_key": SUMMARY_KEY},
               {"id": "r0", "status": "SUCCEEDED", "meta_s3_key": "sgc/ma/PSOR/EUR/r0/meta.tsv.gz",
                "summary_json_s3_key": "sgc/ma/PSOR/EUR/r0/summary.json"}]
    h = Harness(monkeypatch, objects, munge_rows, ma_runs)
    h.original_munge_md5 = MOD.sorted_content_md5(src)
    h.original_objects = dict(objects)
    h.work_dir = tmp_path / "work"
    return h


# ---------------------------------------------------------------------------------------------
# main(): the QA-only guard
# ---------------------------------------------------------------------------------------------

def _nothing_built(h):
    assert h.engines_built == []
    h.client.assert_not_called()
    h.s3.upload_file.assert_not_called()


def test_main_refuses_prod_targets(qa):
    result = CliRunner().invoke(MOD.main, ["--bucket", "dig-data-registry", "--db-name", QA_DB])
    assert result.exit_code != 0 and "dig-data-registry-qa" in result.output
    _nothing_built(qa)
    result = CliRunner().invoke(MOD.main, ["--bucket", "dig-data-registry", "--db-name", "dataregistry",
                                           "--execute", "--work-dir", str(qa.work_dir)])
    assert result.exit_code != 0
    _nothing_built(qa)


@pytest.mark.parametrize("bucket", ["dig-data-registry", "dig-data-registry-qa-copy", "", "DIG-DATA-REGISTRY-QA"])
def test_main_refuses_any_other_bucket(qa, bucket):
    result = CliRunner().invoke(MOD.main, ["--bucket", bucket, "--db-name", QA_DB, "--execute",
                                           "--work-dir", str(qa.work_dir)])
    assert result.exit_code != 0 and "bucket" in result.output
    _nothing_built(qa)


@pytest.mark.parametrize("db_name", ["dataregistry", "dataregistry_qa2", "", "dataregistry_prod"])
def test_main_refuses_any_other_db_name(qa, db_name):
    result = CliRunner().invoke(MOD.main, ["--bucket", QA_BUCKET, "--db-name", db_name, "--execute",
                                           "--work-dir", str(qa.work_dir)])
    assert result.exit_code != 0 and "db-name" in result.output
    _nothing_built(qa)
    assert os.environ["DATA_REGISTRY_DB_NAME"] == "sentinel"             # not even the env var was touched


def test_main_refuses_when_a_db_connection_url_is_in_the_environment(qa, monkeypatch):
    # db.py lets this variable override the DB name entirely, so a prod URL here would bypass --db-name
    monkeypatch.setenv("DATA_REGISTRY_DB_CONNECTION", "mysql+pymysql://u:p@prod-host/dataregistry")
    result = qa.invoke("--execute", "--work-dir", str(qa.work_dir))
    assert result.exit_code != 0
    assert "DATA_REGISTRY_DB_CONNECTION" in result.output and "unset" in result.output
    _nothing_built(qa)
    assert os.environ["DATA_REGISTRY_DB_NAME"] == "sentinel"


def test_main_refuses_when_the_db_connection_variable_is_set_but_empty(qa, monkeypatch):
    monkeypatch.setenv("DATA_REGISTRY_DB_CONNECTION", "")
    result = qa.invoke()
    assert result.exit_code != 0 and "DATA_REGISTRY_DB_CONNECTION" in result.output
    _nothing_built(qa)


def test_main_refuses_an_engine_that_is_not_the_qa_database(qa):
    qa.engine.url.database = "dataregistry"
    result = qa.invoke("--execute", "--work-dir", str(qa.work_dir))
    assert result.exit_code != 0 and "dataregistry_qa" in result.output
    assert qa.engines_built == ["dataregistry_qa"]                      # it was built, then rejected
    qa.engine.dispose.assert_called_once()
    qa.client.assert_not_called()                                       # no S3 client
    qa.s3.upload_file.assert_not_called()
    qa.s3.download_file.assert_not_called()


def test_main_sets_the_db_name_before_building_the_engine(qa):
    result = qa.invoke()
    assert result.exit_code == 0, result.output
    assert qa.engines_built == ["dataregistry_qa"]


def test_main_execute_needs_a_work_dir(qa):
    result = qa.invoke("--execute")
    assert result.exit_code != 0 and "--work-dir" in result.output
    qa.s3.upload_file.assert_not_called()
    qa.s3.download_file.assert_not_called()


# ---------------------------------------------------------------------------------------------
# main(): dry run
# ---------------------------------------------------------------------------------------------

def test_main_dry_run_uploads_nothing(qa):
    result = qa.invoke()

    assert result.exit_code == 0, result.output
    qa.s3.upload_file.assert_not_called()
    qa.s3.download_file.assert_not_called()
    qa.s3.put_object.assert_not_called()
    qa.s3.delete_object.assert_not_called()
    lines = result.output.splitlines()
    assert any(line.startswith("munge") and "f1" in line and MUNGE_KEY in line for line in lines)
    assert any(line.startswith("metal") and "r1" in line and f"{METAL_PREFIX}/metal.tbl.gz" in line
               for line in lines)
    assert not any("f2" in line or "f3" in line or "r0" in line for line in lines)
    assert lines[-1].startswith("dry run") and "1 munge, 1 metal" in "\n".join(lines)
    assert qa.events == []
    assert qa.objects == qa.original_objects                            # nothing in the bucket changed


def test_main_dry_run_of_a_fully_converted_bucket_plans_nothing(qa):
    qa.objects[MUNGE_KEY + ".tbi"] = b"i"
    qa.objects[POS_KEY + ".tbi"] = b"p"
    result = qa.invoke()
    assert result.exit_code == 0 and "0 munge, 0 metal" in result.output


# ---------------------------------------------------------------------------------------------
# main(): --execute
# ---------------------------------------------------------------------------------------------

def test_main_execute_converts_in_place_in_the_right_order(qa, tmp_path):
    result = qa.invoke("--execute", "--work-dir", str(qa.work_dir))

    assert result.exit_code == 0, result.output
    # data, then the JSON advertising the index, then the .tbi (the done marker) last; METAL likewise
    assert qa.upload_order == [MUNGE_KEY, MUNGE_JSON, MUNGE_KEY + ".tbi",
                               POS_KEY, SUMMARY_KEY, POS_KEY + ".tbi"]
    assert "1 munge, 1 metal" in result.output.splitlines()[-1]

    # munge: same keys, same content, now position-sorted and BGZF-indexed
    data, tbi = tmp_path / "new.tsv.gz", tmp_path / "new.tsv.gz.tbi"
    data.write_bytes(qa.uploads[MUNGE_KEY][0])
    tbi.write_bytes(qa.uploads[MUNGE_KEY + ".tbi"][0])
    assert [line.split("\t")[0] for line in _read_gz(data)[1:]] == SORTED_MUNGED_IDS
    assert MOD.sorted_content_md5(str(data)) == qa.original_munge_md5
    assert [r[0] for r in indexed.fetch_region(str(data), str(tbi), "1", 200, 200)] == ["1:200:c"]
    assert qa.uploads[MUNGE_KEY][1] == {"ContentType": "application/gzip"}
    assert qa.uploads[MUNGE_KEY + ".tbi"][1] == {"ContentType": "application/gzip"}
    munge_json = json.loads(qa.uploads[MUNGE_JSON][0])
    assert munge_json == {"file_id": "f1", "n_out": 7, "engine": "sgc_munge 1.1",
                          "tabix": {"seq_col": 2, "pos_col": 3, "skip": 1}}
    assert qa.uploads[MUNGE_JSON][1] == {"ContentType": "application/json"}

    # METAL: new pos index beside the untouched tbl, summary.json gains forest_index
    pdata, ptbi = tmp_path / "pos.tsv.gz", tmp_path / "pos.tsv.gz.tbi"
    pdata.write_bytes(qa.uploads[POS_KEY][0])
    ptbi.write_bytes(qa.uploads[POS_KEY + ".tbi"][0])
    assert [r[2] for r in indexed.fetch_region(str(pdata), str(ptbi), "1", 100, 100)] == ["1:100:C:T"]
    assert qa.uploads[POS_KEY][1] == {"ContentType": "application/gzip"}
    assert qa.uploads[POS_KEY + ".tbi"][1] == {"ContentType": "application/octet-stream"}
    summary = json.loads(qa.uploads[SUMMARY_KEY][0])
    assert summary == {"per_cohort": [{"dataset": "A", "used": True}], "n_variants": 4,
                       "forest_index": "metal.pos.tsv.gz"}
    assert qa.uploads[SUMMARY_KEY][1] == {"ContentType": "application/json"}
    assert f"{METAL_PREFIX}/metal.tbl.gz" not in qa.uploads             # the tbl itself is never rewritten

    # nothing else was touched, and no scratch files remain
    assert set(qa.uploads) == {MUNGE_KEY, MUNGE_KEY + ".tbi", MUNGE_JSON, POS_KEY, POS_KEY + ".tbi", SUMMARY_KEY}
    assert os.listdir(qa.work_dir) == []


def test_main_execute_is_idempotent(qa):
    assert qa.invoke("--execute", "--work-dir", str(qa.work_dir)).exit_code == 0
    qa.events.clear()
    result = qa.invoke("--execute", "--work-dir", str(qa.work_dir))
    assert result.exit_code == 0 and "0 munge, 0 metal" in result.output
    assert qa.events == []


def test_main_execute_aborts_on_a_content_mismatch_before_uploading_that_file(qa, monkeypatch):
    real = MOD.reindex_munged
    calls = []

    def drops_a_row(src, out_dir):
        calls.append(src)
        trimmed = Path(src).with_name("trimmed.tsv.gz")
        lines = _read_gz(src)
        with gzip.open(trimmed, "wt") as fh:
            fh.write("\n".join(lines[:-1]) + "\n")
        return real(str(trimmed), out_dir)

    qa.munge_rows.insert(1, _munge_row("f4", key=PSOR_KEY))
    qa.objects["sgc/munge/PSOR/f4/standardised.tsv.gz"] = qa.objects[MUNGE_KEY]
    qa.objects["sgc/munge/PSOR/f4/munge.json"] = b"{}"
    monkeypatch.setattr(MOD, "reindex_munged", drops_a_row)

    result = qa.invoke("--execute", "--work-dir", str(qa.work_dir))

    assert result.exit_code != 0
    assert isinstance(result.exception, MOD.ContentMismatchError)
    assert "f1" in str(result.exception)
    qa.s3.upload_file.assert_not_called()                               # nothing uploaded at all
    assert len(calls) == 1                                              # the run stopped: f4 never started
    assert not any(key.startswith("sgc/munge/PSOR/f4/") for _, key in qa.events)
    assert os.listdir(qa.work_dir) == []                                # scratch removed even on failure


def test_main_execute_reads_munge_json_before_overwriting_anything(qa):
    del qa.objects[MUNGE_JSON]
    result = qa.invoke("--execute", "--work-dir", str(qa.work_dir))
    assert result.exit_code != 0 and isinstance(result.exception, ClientError)
    qa.s3.upload_file.assert_not_called()
    assert os.listdir(qa.work_dir) == []


def test_main_execute_stops_at_the_first_failure_and_does_not_touch_metal(qa, monkeypatch):
    monkeypatch.setattr(MOD, "reindex_munged", MagicMock(side_effect=ValueError("unexpected header")))
    result = qa.invoke("--execute", "--work-dir", str(qa.work_dir))
    assert result.exit_code != 0 and isinstance(result.exception, ValueError)
    qa.s3.upload_file.assert_not_called()
    assert not any(key.startswith(METAL_PREFIX) for _, key in qa.events)
    assert os.listdir(qa.work_dir) == []


def test_main_execute_leaves_summary_alone_when_the_pos_index_fails(qa, monkeypatch):
    monkeypatch.setattr(MOD, "write_pos_index", MagicMock(side_effect=ValueError("unparseable MarkerName")))
    qa.munge_rows.clear()
    result = qa.invoke("--execute", "--work-dir", str(qa.work_dir))
    assert result.exit_code != 0
    qa.s3.upload_file.assert_not_called()
    assert os.listdir(qa.work_dir) == []


# ---------------------------------------------------------------------------------------------
# main(): an interrupted action is redone by the next run
# ---------------------------------------------------------------------------------------------

class Boom(Exception):
    pass


def _uploads_since(h, mark):
    return [key for kind, key in h.events[mark:] if kind == "upload"]


@pytest.mark.parametrize("fails_at", [POS_KEY, SUMMARY_KEY, POS_KEY + ".tbi"])
def test_metal_interrupted_then_rerun_completes_the_run(qa, tmp_path, fails_at):
    qa.munge_rows.clear()                                                # METAL only
    qa.fail_once[fails_at] = Boom("connection reset")

    first = qa.invoke("--execute", "--work-dir", str(qa.work_dir))

    assert first.exit_code != 0 and isinstance(first.exception, Boom)
    assert POS_KEY + ".tbi" not in qa.objects                            # the marker is never written first
    assert os.listdir(qa.work_dir) == []

    dry = qa.invoke()                                                    # the run is still planned
    assert dry.exit_code == 0 and "0 munge, 1 metal" in dry.output
    assert f"metal r1 {METAL_PREFIX}/metal.tbl.gz" in dry.output

    mark = len(qa.events)
    second = qa.invoke("--execute", "--work-dir", str(qa.work_dir))

    assert second.exit_code == 0, second.output
    assert _uploads_since(qa, mark) == [POS_KEY, SUMMARY_KEY, POS_KEY + ".tbi"]       # marker last
    assert json.loads(qa.objects[SUMMARY_KEY]) == {
        "per_cohort": [{"dataset": "A", "used": True}], "n_variants": 4, "forest_index": "metal.pos.tsv.gz"}
    pdata, ptbi = tmp_path / "pos.tsv.gz", tmp_path / "pos.tsv.gz.tbi"
    pdata.write_bytes(qa.objects[POS_KEY])
    ptbi.write_bytes(qa.objects[POS_KEY + ".tbi"])
    assert [r[2] for r in indexed.fetch_region(str(pdata), str(ptbi), "X", 3, 3)] == ["X:3:G:A"]
    assert os.listdir(qa.work_dir) == []
    third = qa.invoke("--execute", "--work-dir", str(qa.work_dir))       # and now it is done for good
    assert third.exit_code == 0 and "0 munge, 0 metal" in third.output


@pytest.mark.parametrize("fails_at", [MUNGE_KEY, MUNGE_JSON, MUNGE_KEY + ".tbi"])
def test_munge_interrupted_then_rerun_completes_the_file(qa, tmp_path, fails_at):
    qa.ma_runs.clear()                                                   # munge only
    qa.fail_once[fails_at] = Boom("connection reset")

    first = qa.invoke("--execute", "--work-dir", str(qa.work_dir))

    assert first.exit_code != 0 and isinstance(first.exception, Boom)
    assert MUNGE_KEY + ".tbi" not in qa.objects                          # the marker is never written first
    assert os.listdir(qa.work_dir) == []

    dry = qa.invoke()
    assert dry.exit_code == 0 and "1 munge, 0 metal" in dry.output and f"munge f1 {MUNGE_KEY}" in dry.output

    mark = len(qa.events)
    second = qa.invoke("--execute", "--work-dir", str(qa.work_dir))

    assert second.exit_code == 0, second.output
    assert _uploads_since(qa, mark) == [MUNGE_KEY, MUNGE_JSON, MUNGE_KEY + ".tbi"]    # marker last
    assert json.loads(qa.objects[MUNGE_JSON])["tabix"] == {"seq_col": 2, "pos_col": 3, "skip": 1}
    data, tbi = tmp_path / "new.tsv.gz", tmp_path / "new.tsv.gz.tbi"
    data.write_bytes(qa.objects[MUNGE_KEY])
    tbi.write_bytes(qa.objects[MUNGE_KEY + ".tbi"])
    assert [line.split("\t")[0] for line in _read_gz(data)[1:]] == SORTED_MUNGED_IDS
    assert MOD.sorted_content_md5(str(data)) == qa.original_munge_md5     # content unchanged, whichever pass wrote it
    assert [r[0] for r in indexed.fetch_region(str(data), str(tbi), "2", 10, 10)] == ["2:10:f"]
    assert os.listdir(qa.work_dir) == []


# ---------------------------------------------------------------------------------------------
# main(): a succeeded METAL run with no summary_json_s3_key
# ---------------------------------------------------------------------------------------------

def _add_run_without_summary(qa):
    qa.ma_runs.append({"id": "r9", "status": "SUCCEEDED", "meta_s3_key": "sgc/ma/PSOR/EUR/r9/metal.tbl.gz",
                       "summary_json_s3_key": None})


def _touched_r9(qa):
    keys = [c.kwargs["Key"] for c in qa.s3.head_object.call_args_list] + [key for _, key in qa.events]
    return [k for k in keys if "/r9/" in k]


def test_main_dry_run_reports_a_run_without_a_summary_key_and_makes_no_s3_call_for_it(qa):
    _add_run_without_summary(qa)
    result = qa.invoke()
    assert result.exit_code == 0, result.output
    assert "skipped run r9: no summary_json_s3_key" in result.output.splitlines()
    assert "1 munge, 1 metal" in result.output and "1 run(s) skipped" in result.output.splitlines()[-1]
    assert not any(line.startswith("metal r9") for line in result.output.splitlines())
    assert _touched_r9(qa) == []


def test_main_execute_reports_a_run_without_a_summary_key_and_converts_the_rest(qa):
    _add_run_without_summary(qa)
    result = qa.invoke("--execute", "--work-dir", str(qa.work_dir))
    assert result.exit_code == 0, result.output
    assert "skipped run r9: no summary_json_s3_key" in result.output.splitlines()
    assert result.output.splitlines()[-1].startswith("done: converted 1 munge, 1 metal")
    assert "1 run(s) skipped" in result.output.splitlines()[-1]
    assert _touched_r9(qa) == []
    assert POS_KEY + ".tbi" in qa.uploads and MUNGE_KEY + ".tbi" in qa.uploads
