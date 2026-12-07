import os
import threading
import time
from datetime import datetime

import pytest

from dataregistry.api.sgc_forest import ForestError, ForestIO, lookup
from sgc_ma import indexed
from sgc_metal.pos_index import write_pos_index
from sgc_metal.tbl import TBL_COLUMNS
from sgc_munge.columns import OUTPUT_COLUMNS

T_RUN = datetime(2026, 6, 1, 12, 0, 0)
T_BEFORE = datetime(2026, 5, 1, 12, 0, 0)
T_AFTER = datetime(2026, 7, 1, 12, 0, 0)
MARKER = "6:100:A:T"


# ---- fixtures: real indexed files, served through a fake ForestIO --------------------------------

def tbl(marker, **over):
    """A METAL .tbl row for `marker`, with Allele1 = the marker's ALT (as reported)."""
    _, _, ref, alt = marker.split(":")
    row = {"MarkerName": marker, "Allele1": alt.lower(), "Allele2": ref.lower(), "Freq1": "0.3", "FreqSE": "0.01",
           "MinFreq": "0.2", "MaxFreq": "0.4", "Effect": "0.1", "StdErr": "0.04", "P-value": "1e-08",
           "Direction": "+++", "HetISq": "0", "HetChiSq": "0.5", "HetDf": "2", "HetPVal": "0.78",
           "Ncases": "300", "Ncontrols": "900"}
    row.update(over)
    assert list(row) == TBL_COLUMNS
    return row


def crow(marker=MARKER, pos=None, effect="T", other="A", beta="0.1", se="0.1"):
    """A standardised.tsv.gz record for `marker`."""
    chrom, mpos, _, _ = marker.split(":")
    rec = {"SNP_ID": marker, "Chromosome": chrom, "Position": str(pos if pos is not None else mpos),
           "Effect_allele": effect, "Non-effect_allele": other, "Beta": beta, "SE": se, "P-value": "0.04",
           "Effect_AF": "0.3", "Imp_Quality": "0.95", "N_CAS": "100", "N_CON": "200", "RSID": "rs1"}
    assert list(rec) == OUTPUT_COLUMNS
    return rec


def pc(file_id, **over):
    """A summary.json per_cohort entry."""
    entry = {"dataset": "D1", "file_id": file_id, "cohort": f"C-{file_id}", "ancestry": "EUR", "sex": "All",
             "cases": 100, "controls": 200}
    entry.update(over)
    return entry


def skipped(file_id):
    return {"dataset": "D1", "file_id": file_id, "cohort": f"C-{file_id}", "skipped": True, "reason": "not munged"}


class World:
    """Runs, summaries, munge rows and local indexed files, plus counters for what was asked of them."""

    def __init__(self, tmp_path):
        self.tmp = tmp_path
        self.scratch = tmp_path / "scratch"
        self.scratch.mkdir()
        self.runs, self.summaries, self.munge, self.paths = {}, {}, {}, {}
        self.hooks = {}
        self.get_run_calls, self.read_json_calls, self.munge_calls, self.fetch_calls = [], [], [], []
        self._lock = threading.Lock()

    def add_run(self, rid, tbl_rows, per_cohort, *, phenotype="PSOR", ancestry="EUR", sex="All",
                status="SUCCEEDED", meta_name="metal.tbl.gz", forest_index=True, created_at=T_RUN):
        prefix = f"sgc/{rid}"
        self.runs[rid] = {"id": rid, "phenotype": phenotype, "ancestry": ancestry, "sex": sex, "status": status,
                          "label": f"{phenotype} {ancestry} {sex}", "meta_s3_key": f"{prefix}/{meta_name}",
                          "summary_json_s3_key": f"{prefix}/summary.json", "created_at": created_at}
        summary = {"per_cohort": per_cohort}
        if forest_index:
            tbl_path = self.tmp / f"{rid}.tbl"
            tbl_path.write_text("\t".join(TBL_COLUMNS) + "\n"
                                + "".join("\t".join(r[c] for c in TBL_COLUMNS) + "\n" for r in tbl_rows))
            data, _ = write_pos_index(str(tbl_path), str(self.tmp / f"pos_{rid}"), str(self.scratch))
            self.paths[f"{prefix}/metal.pos.tsv.gz"] = data
            summary["forest_index"] = "metal.pos.tsv.gz"
        self.summaries[f"{prefix}/summary.json"] = summary

    def drop_pos_index(self, rid):
        os.remove(self.paths[f"sgc/{rid}/metal.pos.tsv.gz"] + ".tbi")

    def add_cohort(self, fid, rows, *, status="SUCCEEDED", updated_at=T_BEFORE, index=True, with_key=True,
                   with_row=True):
        """`rows` are dicts (see crow) or raw lines. Written in the order munge writes them."""
        lines = [r if isinstance(r, str) else "\t".join(r[c] for c in OUTPUT_COLUMNS) for r in rows]
        lines.sort(key=lambda ln: (indexed.contig_rank(ln.split("\t")[1]), int(ln.split("\t")[2])))
        out = self.tmp / f"munge_{fid}"
        out.mkdir()
        plain = out / "standardised.tsv"
        plain.write_text("\t".join(OUTPUT_COLUMNS) + "\n" + "".join(ln + "\n" for ln in lines))
        gz = out / "standardised.tsv.gz"
        indexed.bgzip_and_index(str(plain), str(gz), seq_col=2, pos_col=3)
        if not index:
            os.remove(str(gz) + ".tbi")
        key = f"munge/{fid}/standardised.tsv.gz"
        self.paths[key] = str(gz)
        if with_row:
            self.munge[fid] = {"file_id": fid, "status": status, "updated_at": updated_at,
                               "standardised_s3_key": key if with_key else None}
        return key

    def cohort_fetches(self):
        return [c for c in self.fetch_calls if c[0].startswith("munge/")]

    def io(self):
        def get_run(rid):
            with self._lock:
                self.get_run_calls.append(rid)
            return self.runs.get(rid)

        def get_munge_rows(ids):
            with self._lock:
                self.munge_calls.append(list(ids))
            return {i: self.munge[i] for i in ids if i in self.munge}

        def read_json(key):
            with self._lock:
                self.read_json_calls.append(key)
            return self.summaries[key]

        def fetch(key, chrom, start, end):
            with self._lock:
                self.fetch_calls.append((key, chrom, start, end))
            hook = self.hooks.get(key)
            if hook:
                hook()
            path = self.paths[key]
            if not os.path.exists(path + ".tbi"):
                return None
            return indexed.fetch_region(path, path + ".tbi", chrom, start, end)

        return ForestIO(get_run=get_run, get_munge_rows=get_munge_rows, read_json=read_json, fetch=fetch)


def run_lookup(w, variant="6:100", run_ids=("r1",), file_ids=None, cohorts=True, **kw):
    return lookup(variant_text=variant, run_ids=list(run_ids), file_ids=file_ids, cohorts=cohorts, io=w.io(), **kw)


def one_run_world(tmp_path, cohort_rows, *, per_cohort=None, direction="+++", tbl_rows=None, **run_kw):
    """One run r1 whose cohorts f1..fN each have the given rows (a dict fid -> rows)."""
    w = World(tmp_path)
    w.add_run("r1", tbl_rows or [tbl(MARKER, Direction=direction)],
              per_cohort if per_cohort is not None else [pc(f) for f in cohort_rows], **run_kw)
    for fid, rows in cohort_rows.items():
        w.add_cohort(fid, rows)
    return w


def by_file(group):
    return {r["file_id"]: r for r in group["cohorts"]}


# ---- happy paths ---------------------------------------------------------------------------------

def test_lookup_happy_one_run(tmp_path):
    w = one_run_world(tmp_path, {
        "f1": [crow(beta="0.1", se="0.1"), crow("6:100:A:C", effect="C", beta="9", se="9")],
        "f2": [crow(effect="A", other="T", beta="-0.2", se="0.2")],            # reported for REF: flipped
        "f3": [crow(beta="0.05", se="0.1")]},
        tbl_rows=[tbl(MARKER), tbl("6:99:G:C"), tbl("6:101:C:G"), tbl("7:100:A:T")])
    res = run_lookup(w)
    assert res["variant"] == {"chrom": "6", "pos": 100, "ref": "A", "alt": "T", "marker": MARKER,
                              "effect_allele": "T"}
    assert res["warnings"] == [] and "markers" not in res and len(res["groups"]) == 1
    (g,) = res["groups"]
    assert g["run"] == {"id": "r1", "phenotype": "PSOR", "ancestry": "EUR", "sex": "All", "label": "PSOR EUR All",
                        "created_at": T_RUN.isoformat()}
    assert (g["pooled"]["marker"], g["pooled"]["beta"], g["pooled"]["orientation"]) == (MARKER, 0.1, "as_reported")
    assert [r["file_id"] for r in g["cohorts"]] == ["f1", "f2", "f3"]
    assert [r["status"] for r in g["cohorts"]] == ["found"] * 3
    assert [r["orientation"] for r in g["cohorts"]] == ["as_reported", "flipped", "as_reported"]
    assert g["cohorts"][1]["beta"] == pytest.approx(0.2)                     # reported for ALT
    assert all(r["in_meta"] and r["warnings"] == [] for r in g["cohorts"])
    assert sum(r["weight_pct"] for r in g["cohorts"]) == pytest.approx(100.0, abs=1e-9)
    assert [r["weight_pct"] for r in g["cohorts"]] == pytest.approx([100 / 2.25, 25 / 2.25, 100 / 2.25])
    assert w.munge_calls == [["f1", "f2", "f3"]]
    assert sorted(c[0] for c in w.fetch_calls) == sorted(["sgc/r1/metal.pos.tsv.gz"] + [
        f"munge/{f}/standardised.tsv.gz" for f in ("f1", "f2", "f3")])
    assert ("sgc/r1/metal.pos.tsv.gz", "6", 100, 100) in w.fetch_calls


def test_lookup_reversed_alleles_use_the_markers_ref_and_alt(tmp_path):
    w = one_run_world(tmp_path, {"f1": [crow()]}, direction="+")
    res = run_lookup(w, variant="chr6:100:t:a")
    assert res["variant"] == {"chrom": "6", "pos": 100, "ref": "A", "alt": "T", "marker": MARKER,
                              "effect_allele": "T"}
    assert len(res["groups"]) == 1


def test_lookup_same_file_in_two_runs_fetched_once(tmp_path):
    w = World(tmp_path)
    w.add_run("r1", [tbl(MARKER, Direction="++")], [pc("f1"), pc("f2")])
    w.add_run("r2", [tbl(MARKER, Direction="?+")], [pc("f1"), pc("f2")], ancestry="Combined")
    w.add_cohort("f1", [crow(se="0.1")])
    w.add_cohort("f2", [crow(se="0.1")])
    res = run_lookup(w, run_ids=["r1", "r2"])
    keys = [c[0] for c in w.cohort_fetches()]
    assert sorted(keys) == ["munge/f1/standardised.tsv.gz", "munge/f2/standardised.tsv.gz"]     # once each
    assert w.munge_calls == [["f1", "f2"]]
    g1, g2 = res["groups"]
    assert (g1["run"]["id"], g2["run"]["id"]) == ("r1", "r2")
    a, b = by_file(g1), by_file(g2)
    assert set(a) == set(b) == {"f1", "f2"}
    assert a["f1"]["in_meta"] is True and a["f1"]["weight_pct"] == pytest.approx(50.0)
    assert b["f1"]["in_meta"] is False and b["f1"]["weight_pct"] is None          # its own in_meta and weight
    assert b["f1"]["status"] == "found" and len(b["f1"]["warnings"]) == 1
    assert b["f2"]["weight_pct"] == pytest.approx(100.0)
    assert a["f1"] is not b["f1"]


def test_lookup_groups_follow_request_order_and_runs_are_deduplicated(tmp_path):
    w = World(tmp_path)
    for rid in ("r1", "r2", "r3"):
        w.add_run(rid, [tbl(MARKER, Direction="+")], [pc("f1")], phenotype=f"P-{rid}")
    w.add_cohort("f1", [crow()])
    res = run_lookup(w, run_ids=["r3", "r1", "r3", "r2", "r1"])
    assert [g["run"]["id"] for g in res["groups"]] == ["r3", "r1", "r2"]
    assert w.get_run_calls == ["r3", "r1", "r2"]
    assert w.munge_calls == [["f1"]]


def test_lookup_run_created_at_none_is_none(tmp_path):
    w = one_run_world(tmp_path, {"f1": [crow()]}, direction="+", created_at=None)
    assert run_lookup(w)["groups"][0]["run"]["created_at"] is None


def test_lookup_skipped_entries_get_no_rows_and_do_not_shift_directions(tmp_path):
    w = World(tmp_path)
    w.add_run("r1", [tbl(MARKER, Direction="+-")], [pc("f1"), skipped("f2"), pc("f3")])
    w.add_cohort("f1", [crow(beta="0.1")])
    w.add_cohort("f2", [crow()])
    w.add_cohort("f3", [crow(beta="-0.1")])
    res = run_lookup(w)
    rows = by_file(res["groups"][0])
    assert list(rows) == ["f1", "f3"]
    assert rows["f3"]["in_meta"] is True and rows["f3"]["warnings"] == []      # its character is "-", index 1
    assert w.munge_calls == [["f1", "f3"]]
    assert all("munge/f2/" not in c[0] for c in w.fetch_calls)


def test_lookup_pooled_p_value_below_double_range_is_exact(tmp_path):
    w = one_run_world(tmp_path, {"f1": [crow()]}, tbl_rows=[tbl(MARKER, **{"P-value": "4.63e-667"})])
    pooled = run_lookup(w)["groups"][0]["pooled"]
    assert pooled["pvalue_str"] == "4.63e-667" and pooled["log10p"] == pytest.approx(-666.3344, abs=1e-3)


# ---- request errors ------------------------------------------------------------------------------

def _unknown(w):
    return ["nope"]


def _failed(w):
    w.add_run("r1", [tbl(MARKER)], [pc("f1")], status="FAILED")
    return ["r1"]


def _predates_metal(w):
    w.add_run("r1", [tbl(MARKER)], [pc("f1")], meta_name="meta.tsv.gz", forest_index=False)
    return ["r1"]


def _not_indexed(w):
    w.add_run("r1", [tbl(MARKER)], [pc("f1")], forest_index=False)
    return ["r1"]


@pytest.mark.parametrize("build, status, text", [
    (_unknown, 404, "nope"),
    (_failed, 422, "r1: not SUCCEEDED"),
    (_predates_metal, 422, "r1: predates METAL"),
    (_not_indexed, 422, "r1: not indexed"),
])
def test_lookup_run_errors(tmp_path, build, status, text):
    w = World(tmp_path)
    run_ids = build(w)
    with pytest.raises(ForestError) as ei:
        run_lookup(w, run_ids=run_ids)
    assert ei.value.status_code == status and text in ei.value.detail
    assert w.munge_calls == [] and w.cohort_fetches() == []


@pytest.mark.parametrize("name", ["metal.tbl.gz", "../other/metal.pos.tsv.gz", "metal.pos.tsv", "", None])
def test_lookup_trusts_forest_index_only_when_it_is_the_known_name(tmp_path, name):
    w = World(tmp_path)
    w.add_run("r1", [tbl(MARKER)], [pc("f1")])
    w.summaries["sgc/r1/summary.json"]["forest_index"] = name
    with pytest.raises(ForestError) as ei:
        run_lookup(w)
    assert ei.value.status_code == 422 and ei.value.detail == "r1: not indexed"
    assert w.fetch_calls == [] and w.munge_calls == []


def test_lookup_failed_run_summary_is_not_read(tmp_path):
    w = World(tmp_path)
    w.add_run("r1", [tbl(MARKER)], [pc("f1")], status="FAILED")
    with pytest.raises(ForestError):
        run_lookup(w)
    assert w.read_json_calls == []


def test_lookup_reports_the_first_bad_run_in_request_order(tmp_path):
    w = World(tmp_path)
    w.add_run("r1", [tbl(MARKER)], [pc("f1")], forest_index=False)
    with pytest.raises(ForestError) as ei:
        run_lookup(w, run_ids=["r1", "nope"])
    assert ei.value.status_code == 422 and "r1: not indexed" in ei.value.detail
    assert w.get_run_calls == ["r1"]


def test_lookup_run_without_summary_key_is_not_indexed(tmp_path):
    w = World(tmp_path)
    w.add_run("r1", [tbl(MARKER)], [pc("f1")])
    w.runs["r1"]["summary_json_s3_key"] = None
    with pytest.raises(ForestError) as ei:
        run_lookup(w)
    assert ei.value.status_code == 422 and "r1: not indexed" in ei.value.detail


def test_lookup_run_without_meta_key_predates_metal(tmp_path):
    w = World(tmp_path)
    w.add_run("r1", [tbl(MARKER)], [pc("f1")])
    w.runs["r1"]["meta_s3_key"] = None
    with pytest.raises(ForestError) as ei:
        run_lookup(w)
    assert ei.value.status_code == 422 and "r1: predates METAL" in ei.value.detail


def test_lookup_too_many_runs(tmp_path):
    w = World(tmp_path)
    with pytest.raises(ForestError) as ei:
        run_lookup(w, run_ids=[f"r{i}" for i in range(21)])
    assert ei.value.status_code == 422
    assert w.get_run_calls == []


def test_lookup_twenty_runs_is_allowed_and_duplicates_do_not_count(tmp_path):
    w = World(tmp_path)
    ids = [f"r{i}" for i in range(20)]
    for rid in ids:
        w.add_run(rid, [tbl(MARKER, Direction="+")], [pc("f1")])
    w.add_cohort("f1", [crow()])
    assert len(run_lookup(w, run_ids=ids + ids)["groups"]) == 20


def test_lookup_no_runs(tmp_path):
    with pytest.raises(ForestError) as ei:
        run_lookup(World(tmp_path), run_ids=[])
    assert ei.value.status_code == 422


def test_lookup_bad_variant_is_rejected_before_any_io(tmp_path):
    w = World(tmp_path)
    w.add_run("r1", [tbl(MARKER)], [pc("f1")])
    with pytest.raises(ForestError) as ei:
        run_lookup(w, variant="6:abc")
    assert ei.value.status_code == 422
    assert w.get_run_calls == [] and w.fetch_calls == []


def test_lookup_too_many_cohort_files(tmp_path):
    ids = [f"f{i:03d}" for i in range(151)]
    w = World(tmp_path)
    w.add_run("r1", [tbl(MARKER, Direction="+" * 151)], [pc(f) for f in ids])
    with pytest.raises(ForestError) as ei:
        run_lookup(w)
    assert ei.value.status_code == 422 and "151" in ei.value.detail
    assert w.munge_calls == [] and w.cohort_fetches() == []


def test_lookup_exactly_150_cohort_files_is_allowed(tmp_path):
    ids = [f"f{i:03d}" for i in range(150)]
    w = World(tmp_path)
    w.add_run("r1", [tbl(MARKER, Direction="+" * 150)], [pc(f) for f in ids])
    for f in ids:
        w.add_cohort(f, [crow()])
    res = run_lookup(w)
    assert len(res["groups"][0]["cohorts"]) == 150
    assert len(w.cohort_fetches()) == 150


def test_lookup_cohort_file_count_is_distinct_across_runs_and_after_the_filter(tmp_path):
    ids = [f"f{i:03d}" for i in range(151)]
    w = World(tmp_path)
    w.add_run("r1", [tbl(MARKER, Direction="+" * 151)], [pc(f) for f in ids])
    w.add_run("r2", [tbl(MARKER, Direction="+" * 151)], [pc(f) for f in ids])
    for f in ids[:3]:
        w.add_cohort(f, [crow()])
    assert len(run_lookup(w, run_ids=["r1"], file_ids=ids[:3])["groups"][0]["cohorts"]) == 3
    with pytest.raises(ForestError) as ei:
        run_lookup(w, run_ids=["r1", "r2"])
    assert ei.value.status_code == 422                       # still 151 distinct, not 302


def test_lookup_unknown_variant_is_404(tmp_path):
    w = one_run_world(tmp_path, {"f1": [crow()]}, direction="+")
    for variant in ("6:100:A:G", "6:5", "7:100"):
        with pytest.raises(ForestError) as ei:
            run_lookup(w, variant=variant)
        assert ei.value.status_code == 404
    assert w.munge_calls == [] and w.cohort_fetches() == []


def test_lookup_ambiguous_position_returns_markers(tmp_path):
    w = World(tmp_path)
    w.add_run("r1", [tbl(MARKER, Direction="+"), tbl("6:100:A:C", Direction="+")], [pc("f1")])
    w.add_cohort("f1", [crow()])
    res = run_lookup(w)
    assert res["groups"] == [] and res["markers"] == ["6:100:A:C", "6:100:A:T"] and len(res["markers"]) == 2
    assert res["warnings"] == []
    assert res["variant"] == {"chrom": "6", "pos": 100, "ref": None, "alt": None, "marker": None,
                              "effect_allele": None}
    assert w.munge_calls == [] and w.cohort_fetches() == []


def test_lookup_ambiguity_across_runs(tmp_path):
    w = World(tmp_path)
    w.add_run("r1", [tbl(MARKER, Direction="+")], [pc("f1")])
    w.add_run("r2", [tbl("6:100:A:C", Direction="+")], [pc("f1")])
    assert run_lookup(w, run_ids=["r1", "r2"])["markers"] == ["6:100:A:C", "6:100:A:T"]
    assert run_lookup(w, run_ids=["r1", "r2"], variant="6:100:C:A")["variant"]["marker"] == "6:100:A:C"


# ---- pooled reads --------------------------------------------------------------------------------

def test_lookup_run_without_the_variant_has_no_pooled_row_and_a_warning(tmp_path):
    w = World(tmp_path)
    w.add_run("r1", [tbl(MARKER, Direction="+")], [pc("f1")])
    w.add_run("r2", [tbl("6:200:G:C", Direction="+")], [pc("f1")], phenotype="T2D", ancestry="AFR", sex="F")
    w.add_cohort("f1", [crow()])
    res = run_lookup(w, run_ids=["r1", "r2"])
    g1, g2 = res["groups"]
    assert g1["pooled"] is not None and g2["pooled"] is None
    assert len(res["warnings"]) == 1
    for part in ("r2", "T2D", "AFR", "F", MARKER):
        assert part in res["warnings"][0]
    (row,) = g2["cohorts"]
    assert row["status"] == "found" and row["in_meta"] is False and row["weight_pct"] is None
    assert by_file(g1)["f1"]["weight_pct"] == pytest.approx(100.0)
    assert len(w.cohort_fetches()) == 1


def test_lookup_pooled_file_without_index_is_not_indexed(tmp_path):
    w = one_run_world(tmp_path, {"f1": [crow()]}, direction="+")
    w.drop_pos_index("r1")
    with pytest.raises(ForestError) as ei:
        run_lookup(w)
    assert ei.value.status_code == 422 and "r1: not indexed" in ei.value.detail


def test_lookup_pooled_read_exception_is_503(tmp_path):
    w = one_run_world(tmp_path, {"f1": [crow()]}, direction="+")

    def boom():
        raise OSError("s3 down")
    w.hooks["sgc/r1/metal.pos.tsv.gz"] = boom
    with pytest.raises(ForestError) as ei:
        run_lookup(w)
    assert ei.value.status_code == 503
    assert ei.value.detail == "could not read meta-analysis results for run r1; try again"
    assert w.munge_calls == [] and w.cohort_fetches() == []


def test_lookup_pooled_read_over_budget_is_503_and_does_not_wait_it_out(tmp_path):
    w = one_run_world(tmp_path, {"f1": [crow()]}, direction="+")
    w.hooks["sgc/r1/metal.pos.tsv.gz"] = lambda: time.sleep(0.5)
    started = time.monotonic()
    with pytest.raises(ForestError) as ei:
        run_lookup(w, budget_s=0.1)
    assert time.monotonic() - started < 0.45
    assert ei.value.status_code == 503 and "run r1" in ei.value.detail
    assert w.munge_calls == []


def test_lookup_pooled_failure_is_503_at_once_without_waiting_for_a_slow_read(tmp_path):
    w = World(tmp_path)
    for rid in ("r1", "r2"):
        w.add_run(rid, [tbl(MARKER, Direction="+")], [pc("f1")])

    def boom():
        raise OSError("s3 down")
    w.hooks["sgc/r1/metal.pos.tsv.gz"] = boom
    w.hooks["sgc/r2/metal.pos.tsv.gz"] = lambda: time.sleep(2)
    started = time.monotonic()
    with pytest.raises(ForestError) as ei:
        run_lookup(w, run_ids=("r1", "r2"), budget_s=5)
    assert time.monotonic() - started < 1.0                                   # not the 2 s of the slow read
    assert ei.value.status_code == 503 and "run r1" in ei.value.detail
    assert w.munge_calls == []


def test_lookup_pooled_failure_names_the_run_that_failed_not_one_still_reading(tmp_path):
    w = World(tmp_path)
    for rid in ("r1", "r2"):
        w.add_run(rid, [tbl(MARKER, Direction="+")], [pc("f1")])

    def boom():
        raise OSError("s3 down")
    w.hooks["sgc/r1/metal.pos.tsv.gz"] = lambda: time.sleep(2)
    w.hooks["sgc/r2/metal.pos.tsv.gz"] = boom
    started = time.monotonic()
    with pytest.raises(ForestError) as ei:
        run_lookup(w, run_ids=("r1", "r2"), budget_s=5)
    assert time.monotonic() - started < 1.0                                   # not the 2 s of the slow read
    assert ei.value.status_code == 503 and "run r2" in ei.value.detail


def test_lookup_unparseable_pooled_record_is_a_500_data_defect_not_a_retry(tmp_path):
    w = World(tmp_path)
    w.add_run("r1", [tbl(MARKER, Direction="+")], [pc("f1")])
    w.add_run("r2", [tbl(MARKER, Direction="+", Effect="not-a-number")], [pc("f1")])
    with pytest.raises(ForestError) as ei:
        run_lookup(w, run_ids=("r1", "r2"))
    assert ei.value.status_code == 500
    assert ei.value.detail == "meta-analysis result for run r2 could not be parsed"
    assert w.munge_calls == []


# ---- cohort reads --------------------------------------------------------------------------------

def test_lookup_missing_contig_is_absent(tmp_path):
    marker = "X:3:G:A"
    w = World(tmp_path)
    w.add_run("r1", [tbl(marker, Direction="+")], [pc("f1")])
    w.add_cohort("f1", [crow("1:5:A:T"), crow("1:9:C:G")])                    # no X rows: contig unknown to the index
    res = run_lookup(w, variant="X:3:G:A")
    (row,) = res["groups"][0]["cohorts"]
    assert row["status"] == "absent" and row["beta"] is None and row["in_meta"] is True
    assert len(row["warnings"]) == 1 and "not found in the cohort" in row["warnings"][0]
    assert w.cohort_fetches() == [("munge/f1/standardised.tsv.gz", "X", 1, 3)]


def test_lookup_variant_not_in_cohort_file_is_absent(tmp_path):
    w = one_run_world(tmp_path, {"f1": [crow(), crow("6:100:A:C", effect="C")], "f2": [crow("6:99:A:T")]},
                      direction="++")
    rows = by_file(run_lookup(w)["groups"][0])
    assert rows["f1"]["status"] == "found" and rows["f1"]["effect_allele_reported"] == "T"    # not the A:C row
    assert rows["f2"]["status"] == "absent" and rows["f2"]["weight_pct"] is None
    assert rows["f1"]["weight_pct"] == pytest.approx(100.0)


def test_lookup_missing_tbi_is_unavailable(tmp_path):
    w = World(tmp_path)
    w.add_run("r1", [tbl(MARKER, Direction="++")], [pc("f1"), pc("f2")])
    w.add_cohort("f1", [crow()], index=False)
    w.add_cohort("f2", [crow()])
    res = run_lookup(w)
    rows = by_file(res["groups"][0])
    assert rows["f1"]["status"] == "unavailable" and rows["f1"]["beta"] is None
    assert rows["f2"]["status"] == "found" and rows["f2"]["weight_pct"] == pytest.approx(100.0)


@pytest.mark.parametrize("kw", [{"with_row": False}, {"status": "FAILED"}, {"status": "RUNNING"}, {"with_key": False}])
def test_lookup_unmunged_is_unavailable(tmp_path, kw):
    w = World(tmp_path)
    w.add_run("r1", [tbl(MARKER, Direction="++")], [pc("f1"), pc("f2")])
    w.add_cohort("f1", [crow()], **kw)
    w.add_cohort("f2", [crow()])
    rows = by_file(run_lookup(w)["groups"][0])
    assert rows["f1"]["status"] == "unavailable"
    assert rows["f2"]["status"] == "found"
    assert [c[0] for c in w.cohort_fetches()] == ["munge/f2/standardised.tsv.gz"]
    assert w.munge_calls == [["f1", "f2"]]


def test_lookup_fetch_exception_is_error_row(tmp_path):
    w = World(tmp_path)
    w.add_run("r1", [tbl(MARKER, Direction="++")], [pc("f1"), pc("f2")])
    key1 = w.add_cohort("f1", [crow()])
    w.add_cohort("f2", [crow()])

    def boom():
        raise OSError("connection reset by peer")
    w.hooks[key1] = boom
    res = run_lookup(w)                                                     # still data
    rows = by_file(res["groups"][0])
    assert rows["f1"]["status"] == "error" and rows["f1"]["beta"] is None
    assert any("connection reset by peer" in m for m in rows["f1"]["warnings"])
    assert rows["f2"]["status"] == "found" and rows["f2"]["weight_pct"] == pytest.approx(100.0)
    assert res["groups"][0]["pooled"] is not None


def test_lookup_exception_without_a_message_still_leaves_a_warning(tmp_path):
    w = one_run_world(tmp_path, {"f1": [crow()]}, direction="+")

    def boom():
        raise RuntimeError()
    w.hooks["munge/f1/standardised.tsv.gz"] = boom
    (row,) = run_lookup(w)["groups"][0]["cohorts"]
    assert row["status"] == "error" and row["warnings"] and row["warnings"][0]


def test_lookup_truncated_cohort_line_is_an_error_row_not_a_crash(tmp_path):
    w = World(tmp_path)
    w.add_run("r1", [tbl(MARKER, Direction="++")], [pc("f1"), pc("f2")])
    w.add_cohort("f1", ["\t".join([MARKER, "6", "100", "T", "A", "0.1"])])      # cut off after Beta
    w.add_cohort("f2", [crow()])
    res = run_lookup(w)
    rows = by_file(res["groups"][0])
    assert rows["f1"]["status"] == "error" and rows["f1"]["weight_pct"] is None
    assert len(rows["f1"]["warnings"]) == 1 and rows["f1"]["warnings"][0]       # the KeyError's text
    assert rows["f2"]["status"] == "found" and rows["f2"]["weight_pct"] == pytest.approx(100.0)


def test_lookup_non_numeric_cohort_value_is_an_error_row(tmp_path):
    w = one_run_world(tmp_path, {"f1": [crow(beta="oops")]}, direction="+")
    (row,) = run_lookup(w)["groups"][0]["cohorts"]
    assert row["status"] == "error" and row["warnings"]


def test_lookup_budget_exhausted_marks_error(tmp_path):
    w = World(tmp_path)
    w.add_run("r1", [tbl(MARKER, Direction="++")], [pc("f1"), pc("f2")])
    slow = w.add_cohort("f1", [crow()])
    w.add_cohort("f2", [crow()])
    w.hooks[slow] = lambda: time.sleep(0.5)
    started = time.monotonic()
    res = run_lookup(w, budget_s=0.1)
    assert time.monotonic() - started < 0.45                                  # does not wait the read out
    rows = by_file(res["groups"][0])
    assert rows["f1"]["status"] == "error" and "timed out after 0.1 s" in rows["f1"]["warnings"][0]
    assert rows["f2"]["status"] == "found" and rows["f2"]["weight_pct"] == pytest.approx(100.0)


def test_lookup_reads_run_in_parallel_on_a_shared_pool(tmp_path):
    ids = [f"f{i}" for i in range(8)]
    w = World(tmp_path)
    w.add_run("r1", [tbl(MARKER, Direction="+" * 8)], [pc(f) for f in ids])
    lock, state = threading.Lock(), {"now": 0, "peak": 0}

    def hook():
        with lock:
            state["now"] += 1
            state["peak"] = max(state["peak"], state["now"])
        time.sleep(0.1)
        with lock:
            state["now"] -= 1
    for f in ids:
        w.hooks[w.add_cohort(f, [crow()])] = hook
    res = run_lookup(w)
    assert all(r["status"] == "found" for r in res["groups"][0]["cohorts"])
    assert state["peak"] > 1


def test_lookup_indel_window_finds_shifted_row(tmp_path):
    marker = "6:100:A:AT"
    w = World(tmp_path)
    w.add_run("r1", [tbl(marker, Direction="+", Allele1="at", Allele2="a")], [pc("f1")])
    w.add_cohort("f1", [crow("6:100:A:AG", pos=1100, effect="AG"),             # another variant in the window
                        crow(marker, pos=1100, effect="AT", other="A"),         # 1,000 bp right of the marker
                        crow("6:5000:A:AT", effect="AT")])                      # outside the window
    res = run_lookup(w, variant="6:100:A:AT")
    (row,) = res["groups"][0]["cohorts"]
    assert row["status"] == "found" and row["effect_allele_reported"] == "AT"
    assert w.cohort_fetches() == [("munge/f1/standardised.tsv.gz", "6", 98, 1702)]


def test_lookup_snv_cohort_reported_with_shared_padding_is_found(tmp_path):
    marker = "6:101:A:G"                      # munged from TA/TG at 100: SNP_ID is the SNV, Position stays 100
    w = World(tmp_path)
    w.add_run("r1", [tbl(marker, Direction="+")], [pc("f1")])
    w.add_cohort("f1", [crow(marker, pos=100, effect="TG", other="TA")])
    res = run_lookup(w, variant=marker)
    (row,) = res["groups"][0]["cohorts"]
    assert row["status"] == "found" and row["effect_allele_reported"] == "TG"
    assert row["in_meta"] is True and row["warnings"] == []
    assert w.cohort_fetches() == [("munge/f1/standardised.tsv.gz", "6", 91, 101)]


def test_lookup_snv_cohort_far_left_of_the_marker_is_absent(tmp_path):
    marker = "6:101:A:T"
    w = World(tmp_path)
    w.add_run("r1", [tbl(marker, Direction="+")], [pc("f1")])
    w.add_cohort("f1", [crow(marker, pos=90)])                                # outside the 10 bp window
    assert run_lookup(w, variant=marker)["groups"][0]["cohorts"][0]["status"] == "absent"


def test_lookup_indel_outside_the_window_is_absent(tmp_path):
    marker = "6:100:A:AT"
    w = World(tmp_path)
    w.add_run("r1", [tbl(marker, Direction="+")], [pc("f1")])
    w.add_cohort("f1", [crow(marker, pos=1703)])
    assert run_lookup(w, variant="6:100")["groups"][0]["cohorts"][0]["status"] == "absent"


def test_lookup_file_id_filter(tmp_path):
    w = one_run_world(tmp_path, {"f1": [crow()], "f2": [crow()], "f3": [crow()]})
    res = run_lookup(w, file_ids=["f3", "f1"])
    assert [r["file_id"] for r in res["groups"][0]["cohorts"]] == ["f1", "f3"]          # per_cohort order
    assert w.munge_calls == [["f1", "f3"]]
    assert sorted(c[0] for c in w.cohort_fetches()) == ["munge/f1/standardised.tsv.gz", "munge/f3/standardised.tsv.gz"]
    assert sum(r["weight_pct"] for r in res["groups"][0]["cohorts"]) == pytest.approx(100.0)


def test_lookup_file_id_filter_matches_exactly_and_may_select_nothing(tmp_path):
    w = one_run_world(tmp_path, {"f1": [crow()], "f10": [crow()]}, direction="++")
    assert [r["file_id"] for r in run_lookup(w, file_ids=["f1"])["groups"][0]["cohorts"]] == ["f1"]
    res = run_lookup(w, file_ids=["zzz"])
    assert res["groups"][0]["cohorts"] == [] and res["groups"][0]["pooled"] is not None


def test_lookup_cohorts_false_skips_munge_reads(tmp_path):
    w = one_run_world(tmp_path, {"f1": [crow()], "f2": [crow()]}, direction="++")
    res = run_lookup(w, cohorts=False)
    assert w.munge_calls == [] and w.cohort_fetches() == []
    (g,) = res["groups"]
    assert g["cohorts"] == [] and g["pooled"]["marker"] == MARKER
    assert res["variant"]["marker"] == MARKER


def test_lookup_flags_munge_changed_since_run(tmp_path):
    w = World(tmp_path)
    w.add_run("r1", [tbl(MARKER, Direction="++")], [pc("f1"), pc("f2")], created_at=T_RUN)
    w.add_cohort("f1", [crow()], updated_at=T_AFTER)
    w.add_cohort("f2", [crow()], updated_at=T_BEFORE)
    rows = by_file(run_lookup(w)["groups"][0])
    assert rows["f1"]["munge_changed_since_run"] is True
    assert any("changed" in m for m in rows["f1"]["warnings"]) and len(rows["f1"]["warnings"]) == 1
    assert rows["f2"]["munge_changed_since_run"] is False and rows["f2"]["warnings"] == []


def test_lookup_munge_changed_is_judged_per_run(tmp_path):
    w = World(tmp_path)
    w.add_run("old", [tbl(MARKER, Direction="+")], [pc("f1")], created_at=T_BEFORE - (T_RUN - T_BEFORE))
    w.add_run("new", [tbl(MARKER, Direction="+")], [pc("f1")], created_at=T_RUN)
    w.add_cohort("f1", [crow()], updated_at=T_BEFORE)
    old, new = run_lookup(w, run_ids=["old", "new"])["groups"]
    assert old["cohorts"][0]["munge_changed_since_run"] is True
    assert new["cohorts"][0]["munge_changed_since_run"] is False
    assert len(w.cohort_fetches()) == 1


def test_lookup_munge_changed_is_false_when_a_timestamp_is_missing(tmp_path):
    w = one_run_world(tmp_path, {"f1": [crow()]}, direction="+", created_at=None)
    w.munge["f1"]["updated_at"] = T_AFTER
    assert run_lookup(w)["groups"][0]["cohorts"][0]["munge_changed_since_run"] is False
    w.runs["r1"]["created_at"] = T_RUN
    w.munge["f1"]["updated_at"] = None
    assert run_lookup(w)["groups"][0]["cohorts"][0]["munge_changed_since_run"] is False


def test_lookup_sign_disagreement_uses_the_runs_direction(tmp_path):
    w = World(tmp_path)
    w.add_run("r1", [tbl(MARKER, Direction="+")], [pc("f1")])
    w.add_cohort("f1", [crow(beta="-0.1")])                                     # METAL said "+"
    (row,) = run_lookup(w)["groups"][0]["cohorts"]
    assert len(row["warnings"]) == 1 and "sign" in row["warnings"][0]
