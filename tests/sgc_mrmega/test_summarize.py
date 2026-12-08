import json
import urllib.error
from pathlib import Path

import pytest

from sgc_mrmega import summarize
from sgc_mrmega.summarize import SummaryError, estimate_cost_usd, summarize_results, task_limits

_P_NAMES = ("association", "ancestry_het", "residual_het")


def _header(pc, fixed):
    p = "P.value" if fixed else "P-value"
    return (["MarkerName", "Chromosome", "Position", "EA", "NEA", "EAF", "Nsample", "Ncohort", "Effects"]
            + [f"{kind}_{i}" for i in range(pc + 1) for kind in ("beta", "se")]
            + [col for name in _P_NAMES for col in (f"chisq_{name}", f"ndf_{name}", f"{p}_{name}")]
            + ["lnBF", "Comments"])


def _line(pc, fixed, row):
    """One tab-separated result row: filler in every column but the ones the summary reads."""
    values = {name: "1" for name in _header(pc, fixed)}
    p = "P.value" if fixed else "P-value"
    values.update(MarkerName=row["marker"], Ncohort=str(row["ncohort"]), Comments=row["comments"])
    for name, value in zip(_P_NAMES, row["fixed_p" if fixed else "raw_p"]):
        values[f"{p}_{name}"] = value
    return "\t".join(values[name] for name in _header(pc, fixed))


def _row(marker, ncohort=6, comments="NA", raw_p=("NA", "NA", "NA"), fixed_p=("NA", "NA", "NA")):
    return {"marker": marker, "ncohort": ncohort, "comments": comments, "raw_p": raw_p, "fixed_p": fixed_p}


def _write_pair(tmp_path, rows, pc=3, fixed_rows=None):
    """A raw/fixed result pair; fixed_rows (default: rows) lets a test make the two files disagree."""
    raw, fixed = tmp_path / "mrmega.result", tmp_path / "mrmega.result.fixedP"
    for path, is_fixed, content in ((raw, False, rows), (fixed, True, rows if fixed_rows is None else fixed_rows)):
        lines = ["\t".join(_header(pc, is_fixed))] + [_line(pc, is_fixed, r) for r in content]
        path.write_text("\n".join(lines) + "\n")
    return str(raw), str(fixed)


def test_summarize_counts(tmp_path):
    rows = [
        _row("rs1", 1, "SmallCohortCount"),
        _row("rs2", 2, "SmallCohortCount"),
        _row("rs3", 6, "NA", raw_p=("1.2e-09", "0.5", "0.5"), fixed_p=("1e-9", "0.5", "0.5")),
        _row("rs4", 7, "NA", raw_p=("0.2", "0.5", "0.5"), fixed_p=("0.2", "0.5", "0.5")),
        _row("rs5", 6, "collinear"),
    ]
    raw, fixed = _write_pair(tmp_path, rows)
    s = summarize_results(raw, fixed, 3)
    assert s["n_markers"] == 5
    assert s["ncohort_hist"] == {"1": 1, "2": 1, "3": 0, "4": 0, "5": 0, ">=6": 3}
    assert s["n_analysed"] == 2 and s["comments"] == {"SmallCohortCount": 2, "collinear": 1}
    assert s["n_genome_wide_sig"] == 1


def test_ncohort_histogram_follows_pc(tmp_path):
    raw, fixed = _write_pair(tmp_path, [_row("rs1", 1), _row("rs2", 4), _row("rs3", 5), _row("rs4", 9)], pc=2)
    assert list(summarize_results(raw, fixed, 2)["ncohort_hist"].items()) == \
        [("1", 1), ("2", 0), ("3", 0), ("4", 1), (">=5", 2)]


def test_genome_wide_significance_uses_the_fixed_association_p_and_sig(tmp_path):
    rows = [_row("rs1", raw_p=("0", "0", "0"), fixed_p=("1e-300", "1e-300", "1e-300")),   # underflowed raw p, fixed
            _row("rs2", raw_p=("0.9", "0.9", "0.9"), fixed_p=("5e-8", "1e-20", "1e-20")),  # == sig: not below it
            _row("rs3", raw_p=("0.9", "0.9", "0.9"), fixed_p=("4.9e-8", "0.9", "0.9"))]
    raw, fixed = _write_pair(tmp_path, rows)
    assert summarize_results(raw, fixed, 3)["n_genome_wide_sig"] == 2
    assert summarize_results(raw, fixed, 3, sig=1e-10)["n_genome_wide_sig"] == 1


def test_fixp_check(tmp_path):
    rows = [_row("rs1", raw_p=("0.0123", "0.5", "NA"), fixed_p=("0.012300004", "0.50", "NA")),
            _row("rs2", raw_p=("0", "0.25", "0.25"), fixed_p=("1e-300", "0.25", "0.25"))]
    raw, fixed = _write_pair(tmp_path, rows)
    s = summarize_results(raw, fixed, 3)
    assert s["fixp_check"]["n_values_changed"] == 2
    assert s["fixp_check"]["n_underflow_recovered"] == 1
    assert s["fixp_check"]["max_rel_diff_raw_p_gt_1e-12"] == pytest.approx(3.25e-7, rel=1e-3)


def test_fixp_check_thresholds_and_all_three_p_columns(tmp_path):
    rows = [_row("rs1", raw_p=("1e-14", "1e-13", "1e-12"), fixed_p=("2e-14", "2e-13", "2e-12")),
            _row("rs2", raw_p=("2e-12", "NA", "0.5"), fixed_p=("3e-12", "NA", "0.5"))]
    raw, fixed = _write_pair(tmp_path, rows)
    check = summarize_results(raw, fixed, 3)["fixp_check"]
    assert check["n_values_changed"] == 4
    assert check["n_underflow_recovered"] == 1     # only raw <= 1e-14
    # only raw > 1e-12 is tracked: 2e-12 -> 3e-12 (rel 0.5); 1e-12 itself is not > 1e-12
    assert check["max_rel_diff_raw_p_gt_1e-12"] == pytest.approx(0.5)


def test_real_mrmega_nan_heterogeneity_p_values(tmp_path):
    # Captured from MR-MEGA v0.2 and fixP.r: a marker whose cohorts agree exactly has chisq_het 0, which MR-MEGA
    # prints as a nan p-value and fixP.r turns into 1. Its association chisq is 1350, and the raw p of 1.9082e-17
    # is off by 270 orders of magnitude (fixP.r: 4.8e-291).
    rows = [_row("1:1000000:A:G", raw_p=("1.9082e-17", "nan", "nan"), fixed_p=("4.79922831514042e-291", "1", "1"))]
    raw, fixed = _write_pair(tmp_path, rows)
    s = summarize_results(raw, fixed, 3)
    assert s["n_analysed"] == 1 and s["n_genome_wide_sig"] == 1
    assert s["fixp_check"] == {"n_values_changed": 1, "max_rel_diff_raw_p_gt_1e-12": 0.0, "n_underflow_recovered": 1}


def test_fixp_check_without_any_finite_pair(tmp_path):
    raw, fixed = _write_pair(tmp_path, [_row("rs1", 1, "SmallCohortCount")])
    assert summarize_results(raw, fixed, 3)["fixp_check"] == \
        {"n_values_changed": 0, "max_rel_diff_raw_p_gt_1e-12": 0.0, "n_underflow_recovered": 0}


def test_row_mismatch_raises(tmp_path):
    rows = [_row("rs1"), _row("rs2"), _row("rs3")]
    raw, fixed = _write_pair(tmp_path, rows, fixed_rows=[rows[0], rows[2], rows[1]])
    with pytest.raises(SummaryError, match="row 2.*rs2.*rs3"):
        summarize_results(raw, fixed, 3)


@pytest.mark.parametrize("n_raw, n_fixed, shorter", [(3, 2, "mrmega.result.fixedP"), (2, 3, "mrmega.result")])
def test_row_count_mismatch_raises(tmp_path, n_raw, n_fixed, shorter):
    rows = [_row("rs1"), _row("rs2"), _row("rs3")]
    raw, fixed = _write_pair(tmp_path, rows[:n_raw], fixed_rows=rows[:n_fixed])
    with pytest.raises(SummaryError, match=rf"row count differs: \S*{shorter} ends after row 2"):
        summarize_results(raw, fixed, 3)


def test_missing_column_raises_naming_the_file(tmp_path):
    raw, fixed = _write_pair(tmp_path, [_row("rs1")])
    # the raw spelling of the p header in the fixed file
    Path(fixed).write_text(Path(fixed).read_text().replace("P.value_association", "P-value_association"))
    with pytest.raises(SummaryError, match="mrmega.result.fixedP.*P.value_association"):
        summarize_results(raw, fixed, 3)
    raw, fixed = _write_pair(tmp_path, [_row("rs1")])
    Path(raw).write_text(Path(raw).read_text().replace("Comments", "Remarks"))
    with pytest.raises(SummaryError, match="mrmega.result.*Comments"):
        summarize_results(raw, fixed, 3)


def test_unreadable_values_raise(tmp_path):
    raw, fixed = _write_pair(tmp_path, [_row("rs1", raw_p=("oops", "NA", "NA"), fixed_p=("0.5", "NA", "NA"))])
    with pytest.raises(SummaryError, match="oops"):
        summarize_results(raw, fixed, 3)
    raw, fixed = _write_pair(tmp_path, [_row("rs1", ncohort="x")])
    with pytest.raises(SummaryError, match="Ncohort"):
        summarize_results(raw, fixed, 3)


def test_estimate_cost():
    assert estimate_cost_usd(16, 120, 3600) == 1.18
    assert estimate_cost_usd(16, 120, 1800) == 0.59
    assert estimate_cost_usd(4, 30, 0) == 0.0


def test_task_limits_none_without_env(monkeypatch):
    monkeypatch.delenv("ECS_CONTAINER_METADATA_URI_V4", raising=False)
    assert task_limits() is None


class _Response:
    def __init__(self, payload):
        self._payload = payload

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def read(self, *args):
        return self._payload


def _fake_urlopen(monkeypatch, payload=None, error=None):
    calls = []

    def urlopen(url, timeout=None):
        calls.append((url, timeout))
        if error:
            raise error
        return _Response(payload)

    monkeypatch.setattr(summarize.urllib.request, "urlopen", urlopen)
    return calls


def test_task_limits_parses(monkeypatch):
    calls = _fake_urlopen(monkeypatch, json.dumps({"Limits": {"CPU": 16, "Memory": 122880}}).encode())
    assert task_limits("http://x") == {"vcpu": 16, "memory_gb": 120.0}
    assert calls == [("http://x/task", 2.0)]


def test_task_limits_reads_the_v4_env_var_and_passes_the_timeout(monkeypatch):
    monkeypatch.setenv("ECS_CONTAINER_METADATA_URI_V4", "http://169.254.170.2/v4/abc")
    calls = _fake_urlopen(monkeypatch, json.dumps({"Limits": {"CPU": 0.5, "Memory": 1024}}).encode())
    assert task_limits(timeout=0.5) == {"vcpu": 0.5, "memory_gb": 1.0}
    assert calls == [("http://169.254.170.2/v4/abc/task", 0.5)]


@pytest.mark.parametrize("failure", [
    {"error": urllib.error.URLError("unreachable")},
    {"error": TimeoutError("slow")},
    {"payload": b"not json"},
    {"payload": b'{"Cluster": "c"}'},
    {"payload": b'{"Limits": {"CPU": 16}}'},
])
def test_task_limits_none_on_any_error(monkeypatch, failure):
    _fake_urlopen(monkeypatch, **failure)
    assert task_limits("http://x") is None
