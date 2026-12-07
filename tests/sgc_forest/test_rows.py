import math

import pytest

from dataregistry.api.sgc_forest import (INDEL_WINDOW_BP, MAX_COHORT_FILES, MAX_RUNS, MAX_WORKERS,
                                         REQUEST_BUDGET_S, TSV_COLUMNS, ForestError, Variant, add_weights,
                                         cohort_row, cohort_window, direction_index, parse_variant, pooled_row,
                                         resolve_marker, row_warnings, to_tsv, tsv_filename)
from sgc_metal.pos_index import POS_COLUMNS
from sgc_munge.columns import OUTPUT_COLUMNS

POOLED_KEYS = ["marker", "allele1", "allele2", "orientation", "beta", "se", "ci_low", "ci_high", "or",
               "or_ci_low", "or_ci_high", "pvalue_str", "log10p", "freq", "i2", "het_chisq", "het_df",
               "het_p", "ncases", "ncontrols", "direction", "n_cohorts"]
COHORT_KEYS = ["file_id", "cohort", "dataset", "ancestry", "sex", "cases", "controls", "status", "orientation",
               "effect_allele_reported", "other_allele_reported", "beta", "se", "ci_low", "ci_high", "or",
               "or_ci_low", "or_ci_high", "pvalue_str", "log10p", "eaf", "info", "n_cas", "n_con", "rsid",
               "in_meta", "weight_pct", "munge_changed_since_run", "warnings"]
VALUE_KEYS = [k for k in COHORT_KEYS if k not in ("file_id", "cohort", "dataset", "ancestry", "sex", "cases",
                                                  "controls", "status", "in_meta", "munge_changed_since_run",
                                                  "weight_pct", "warnings")]

_POOLED_COLUMN = {"allele1": "Allele1", "allele2": "Allele2", "freq1": "Freq1", "effect": "Effect",
                  "stderr": "StdErr", "pvalue": "P-value", "direction": "Direction", "i2": "HetISq",
                  "chisq": "HetChiSq", "df": "HetDf", "hetp": "HetPVal", "ncases": "Ncases",
                  "ncontrols": "Ncontrols"}
_COHORT_COLUMN = {"effect": "Effect_allele", "other": "Non-effect_allele", "beta": "Beta", "se": "SE",
                  "pvalue": "P-value", "eaf": "Effect_AF", "info": "Imp_Quality", "n_cas": "N_CAS",
                  "n_con": "N_CON", "rsid": "RSID"}


def _pos_rec(marker, **over):
    chrom, pos, ref, alt = marker.split(":")
    rec = dict.fromkeys(POS_COLUMNS, "NA")
    rec.update({"Chromosome": chrom, "Position": pos, "MarkerName": marker, "Allele1": alt.lower(),
                "Allele2": ref.lower(), "Freq1": "0.3", "FreqSE": "0.01", "MinFreq": "0.2", "MaxFreq": "0.4",
                "Effect": "0.1", "StdErr": "0.05", "P-value": "1e-06", "Direction": "++", "HetISq": "12.5",
                "HetChiSq": "1.2", "HetDf": "1", "HetPVal": "0.27", "Ncases": "300", "Ncontrols": "900"})
    rec.update({_POOLED_COLUMN[k]: v for k, v in over.items()})
    return rec


def _cohort_rec(**over):
    rec = {"SNP_ID": "6:100:A:T", "Chromosome": "6", "Position": "100", "Effect_allele": "T",
           "Non-effect_allele": "A", "Beta": "0.1", "SE": "0.05", "P-value": "0.04", "Effect_AF": "0.3",
           "Imp_Quality": "0.95", "N_CAS": "100", "N_CON": "200", "RSID": "rs1"}
    rec.update({_COHORT_COLUMN[k]: v for k, v in over.items()})
    assert list(rec) == OUTPUT_COLUMNS
    return rec


def _meta(file_id="f1", cohort="C1", **over):
    m = {"dataset": "D1", "file_id": file_id, "cohort": cohort, "ancestry": "EUR", "sex": "All", "cases": 100,
         "controls": 200}
    m.update(over)
    return m


def _cohort(rec=None, **kw):
    kw = {"marker": "6:100:A:T", "status": "found", "direction_char": "+", "a1_is_alt": True,
          "munge_changed": False, **kw}
    return cohort_row(_meta(), _cohort_rec() if rec is None else rec, **kw)


# ---- constants and ForestError -------------------------------------------------------------------

def test_limits():
    assert (MAX_RUNS, MAX_COHORT_FILES, REQUEST_BUDGET_S, MAX_WORKERS, INDEL_WINDOW_BP) == (20, 150, 30.0, 16, 1600)


def test_forest_error_carries_status_and_detail():
    e = ForestError(404, "no such variant")
    assert (e.status_code, e.detail, str(e)) == (404, "no such variant", "no such variant")
    assert isinstance(e, Exception)


# ---- parse_variant -------------------------------------------------------------------------------

def test_parse_variant_normalises_input():
    assert parse_variant("chr6:31274954:t:a") == Variant("6", 31274954, "T", "A")
    assert parse_variant("23:5") == Variant("X", 5, None, None)


def test_parse_variant_more_loose_forms():
    assert parse_variant("  CHR24:7:a:c ") == Variant("Y", 7, "A", "C")
    assert parse_variant("x:12") == Variant("X", 12, None, None)
    assert parse_variant("1:100:A:ATT") == Variant("1", 100, "A", "ATT")
    assert parse_variant("1:0100") == Variant("1", 100, None, None)


@pytest.mark.parametrize("bad", ["6", "6:abc", "MT:1", "6:1:A", "6:0",
                                 "", "chr", "6:", ":5", "25:1", "0:1", "06:1", "6:-5", "6:1.5", "6:1_0",
                                 "6:1:A:", "6:1::T", "6:1:A:T:G", "6:1:A:U", "6:1:A:1", "6:1:A:-"])
def test_parse_variant_rejects(bad):
    with pytest.raises(ForestError) as ei:
        parse_variant(bad)
    assert ei.value.status_code == 422
    assert "chrom:pos" in ei.value.detail          # names the expected forms


def test_parse_variant_n_alleles_allowed():
    assert parse_variant("1:5:n:a") == Variant("1", 5, "N", "A")


def test_variant_is_frozen():
    with pytest.raises(AttributeError):
        Variant("6", 1, None, None).pos = 2


# ---- resolve_marker ------------------------------------------------------------------------------

def test_resolve_marker_matches_reversed_alleles():
    assert resolve_marker(Variant("6", 100, "T", "A"), ["6:100:A:T"]) == "6:100:A:T"


def test_resolve_marker_prefers_given_order_and_returns_the_listed_marker():
    assert resolve_marker(Variant("6", 100, "A", "T"), ["6:100:T:A", "6:100:A:T"]) == "6:100:A:T"
    assert resolve_marker(Variant("6", 100, "A", "T"), ["6:100:T:A"]) == "6:100:T:A"


def test_resolve_marker_with_alleles_not_listed_is_404():
    with pytest.raises(ForestError) as ei:
        resolve_marker(Variant("6", 100, "A", "G"), ["6:100:A:T"])
    assert ei.value.status_code == 404 and ei.value.detail.startswith("no meta-analysis has variant ")
    assert "6:100:A:G" in ei.value.detail


def test_resolve_marker_single_without_alleles_returns_the_marker():
    assert resolve_marker(Variant("6", 100, None, None), ["6:100:A:T"]) == "6:100:A:T"
    assert resolve_marker(Variant("6", 100, None, None), ["6:100:A:T", "6:100:A:T"]) == "6:100:A:T"


def test_resolve_marker_several_without_alleles_returns_sorted_list():
    assert resolve_marker(Variant("6", 100, None, None), ["6:100:A:T", "6:100:A:C"]) == ["6:100:A:C", "6:100:A:T"]


def test_resolve_marker_none_is_404():
    with pytest.raises(ForestError) as ei:
        resolve_marker(Variant("6", 100, None, None), [])
    assert ei.value.status_code == 404 and "6:100" in ei.value.detail
    with pytest.raises(ForestError) as ei:
        resolve_marker(Variant("6", 100, "A", "T"), [])
    assert ei.value.status_code == 404


# ---- cohort_window, direction_index --------------------------------------------------------------

def test_cohort_window_snv_and_indel():
    assert cohort_window("6:100:A:T") == (90, 100)        # ends at the position; room to the left for a padded report
    assert cohort_window("6:100:A:ATT") == (97, 1703)


def test_cohort_window_snv_near_the_start_of_the_contig():
    assert cohort_window("6:5:A:T") == (1, 5)
    assert cohort_window("6:1:A:T") == (1, 1)


def test_cohort_window_deletion_and_start_of_contig():
    assert cohort_window("6:100:ATT:A") == (97, 1703)
    assert cohort_window("6:2:A:AT") == (1, 1604)         # clamped at 1
    assert cohort_window("6:100:AT:GC") == (98, 1702)     # MNP is not single-base


def test_direction_index_skips_unused_entries():
    pc = [{"file_id": "a"}, {"file_id": "b", "skipped": True}, {"file_id": "c"}]
    assert direction_index(pc) == {"a": 0, "c": 1}


def test_direction_index_empty_and_all_skipped():
    assert direction_index([]) == {}
    assert direction_index([{"file_id": "a", "skipped": True}]) == {}


# ---- pooled_row ----------------------------------------------------------------------------------

def test_pooled_row_keys_and_as_reported():
    r = pooled_row(_pos_rec("6:100:A:T"), "6:100:A:T")
    assert list(r) == POOLED_KEYS
    assert r["marker"] == "6:100:A:T" and (r["allele1"], r["allele2"]) == ("T", "A")   # upper-cased
    assert r["orientation"] == "as_reported" and r["beta"] == 0.1 and r["freq"] == 0.3
    assert r["se"] == 0.05 and r["pvalue_str"] == "1e-06" and r["log10p"] == pytest.approx(-6)
    assert (r["i2"], r["het_chisq"], r["het_df"], r["het_p"]) == (12.5, 1.2, 1, 0.27)
    assert isinstance(r["het_df"], int)
    assert (r["ncases"], r["ncontrols"], r["direction"], r["n_cohorts"]) == (300, 900, "++", 2)


def test_pooled_row_flips_when_allele1_is_ref():
    r = pooled_row(_pos_rec("6:100:A:T", allele1="a", allele2="t", effect="0.2", freq1="0.3"), "6:100:A:T")
    assert r["orientation"] == "flipped" and r["beta"] == pytest.approx(-0.2) and r["freq"] == pytest.approx(0.7)
    assert (r["allele1"], r["allele2"]) == ("A", "T")      # METAL's, not re-ordered


def test_pooled_row_flipped_frequency_has_no_float_noise():
    r = pooled_row(_pos_rec("6:100:A:T", allele1="a", allele2="t", freq1="0.8"), "6:100:A:T")
    assert r["orientation"] == "flipped" and r["freq"] == 0.2          # not 0.19999999999999996


def test_pooled_row_unresolved_keeps_metal_values():
    r = pooled_row(_pos_rec("6:100:AT:GC", allele1="ta", allele2="cg", effect="0.2", freq1="0.3"), "6:100:AT:GC")
    assert r["orientation"] == "unresolved" and r["beta"] == 0.2 and r["freq"] == 0.3


def test_pooled_row_derived_values_use_the_alt_oriented_beta():
    r = pooled_row(_pos_rec("6:100:A:T", allele1="a", allele2="t", effect="0.2", stderr="0.1"), "6:100:A:T")
    assert r["ci_low"] == pytest.approx(-0.2 - 1.96 * 0.1) and r["ci_high"] == pytest.approx(-0.2 + 1.96 * 0.1)
    assert r["or"] == pytest.approx(math.exp(-0.2))
    assert r["or_ci_low"] == pytest.approx(math.exp(-0.2 - 0.196))
    assert r["or_ci_high"] == pytest.approx(math.exp(-0.2 + 0.196))


def test_pooled_row_keeps_tiny_pvalue_string():
    r = pooled_row(_pos_rec("6:100:A:T", pvalue="4.63e-667"), "6:100:A:T")
    assert r["pvalue_str"] == "4.63e-667" and r["log10p"] == pytest.approx(-666.3344, abs=1e-3)


@pytest.mark.parametrize("p", ["NA", "", "nan", "0"])
def test_pooled_row_log10p_none_when_not_finite(p):
    r = pooled_row(_pos_rec("6:100:A:T", pvalue=p), "6:100:A:T")
    assert r["log10p"] is None


def test_pooled_row_missing_pvalue_has_no_string():
    assert pooled_row(_pos_rec("6:100:A:T", pvalue="NA"), "6:100:A:T")["pvalue_str"] is None
    assert pooled_row(_pos_rec("6:100:A:T", pvalue="0"), "6:100:A:T")["pvalue_str"] == "0"


def test_pooled_row_na_fields_are_none():
    rec = _pos_rec("6:100:A:T", freq1="NA", i2="", chisq="nan", df="NA", hetp="NA", ncases="NA", ncontrols="NA")
    r = pooled_row(rec, "6:100:A:T")
    assert all(r[k] is None for k in ("freq", "i2", "het_chisq", "het_df", "het_p", "ncases", "ncontrols"))
    r = pooled_row(_pos_rec("6:100:A:T", allele1="a", allele2="t", freq1="NA", effect="NA", stderr="NA"),
                   "6:100:A:T")
    assert r["freq"] is None and r["beta"] is None and r["se"] is None and r["orientation"] == "flipped"
    assert all(r[k] is None for k in ("ci_low", "ci_high", "or", "or_ci_low", "or_ci_high"))


def test_pooled_row_numbers_are_finite_or_none():
    r = pooled_row(_pos_rec("6:100:A:T", effect="1000", stderr="1000"), "6:100:A:T")   # exp overflows
    assert r["or"] is None and r["or_ci_high"] is None and r["or_ci_low"] == pytest.approx(math.exp(1000 - 1960))
    r = pooled_row(_pos_rec("6:100:A:T", effect="inf", freq1="-inf", i2="inf"), "6:100:A:T")
    assert r["beta"] is None and r["freq"] is None and r["i2"] is None
    for r in (pooled_row(_pos_rec("6:100:A:T", effect="1e308", stderr="1e308"), "6:100:A:T"),
              pooled_row(_pos_rec("6:100:A:T", effect="-1e308", stderr="1e308"), "6:100:A:T")):
        assert all(v is None or not isinstance(v, float) or math.isfinite(v) for v in r.values())


def test_pooled_row_flipping_zero_beta_does_not_give_negative_zero():
    r = pooled_row(_pos_rec("6:100:A:T", allele1="a", allele2="t", effect="0"), "6:100:A:T")
    assert r["beta"] == 0.0 and math.copysign(1.0, r["beta"]) == 1.0


def test_pooled_row_n_cohorts_counts_used_directions():
    assert pooled_row(_pos_rec("6:100:A:T", direction="+?-0"), "6:100:A:T")["n_cohorts"] == 3


# ---- cohort_row ----------------------------------------------------------------------------------

def test_cohort_row_found_as_reported():
    r = _cohort()
    assert list(r) == COHORT_KEYS
    assert (r["file_id"], r["cohort"], r["dataset"], r["ancestry"], r["sex"]) == ("f1", "C1", "D1", "EUR", "All")
    assert (r["cases"], r["controls"], r["status"]) == (100, 200, "found")
    assert r["orientation"] == "as_reported"
    assert (r["effect_allele_reported"], r["other_allele_reported"]) == ("T", "A")
    assert r["beta"] == 0.1 and r["se"] == 0.05 and r["eaf"] == 0.3 and r["info"] == 0.95
    assert (r["n_cas"], r["n_con"], r["rsid"]) == (100, 200, "rs1")
    assert r["pvalue_str"] == "0.04" and r["log10p"] == pytest.approx(math.log10(0.04))
    assert r["ci_low"] == pytest.approx(0.1 - 1.96 * 0.05) and r["ci_high"] == pytest.approx(0.1 + 1.96 * 0.05)
    assert r["or"] == pytest.approx(math.exp(0.1))
    assert r["or_ci_low"] == pytest.approx(math.exp(0.1 - 0.098)) and r["or_ci_high"] == pytest.approx(math.exp(0.198))
    assert r["in_meta"] is True and r["weight_pct"] is None and r["munge_changed_since_run"] is False
    assert r["warnings"] == []


def test_cohort_row_found_flipped_lowercase_reported():
    r = _cohort(_cohort_rec(effect="a", other="t", beta="0.2", eaf="0.3"))
    assert r["orientation"] == "flipped"
    assert r["beta"] == pytest.approx(-0.2) and r["eaf"] == pytest.approx(0.7)
    assert (r["effect_allele_reported"], r["other_allele_reported"]) == ("a", "t")    # as in the file
    assert r["ci_low"] == pytest.approx(-0.2 - 1.96 * 0.05) and r["or"] == pytest.approx(math.exp(-0.2))


def test_cohort_row_flipped_frequency_has_no_float_noise():
    r = _cohort(_cohort_rec(effect="a", other="t", eaf="0.8"))
    assert r["orientation"] == "flipped" and r["eaf"] == 0.2
    assert _cohort(_cohort_rec(effect="a", other="t", eaf="0"))["eaf"] == 1.0
    assert _cohort(_cohort_rec(effect="a", other="t", eaf="1"))["eaf"] == 0.0


def test_cohort_row_found_unresolved_keeps_reported_values():
    r = _cohort(_cohort_rec(effect="C", other="G", beta="0.2", eaf="0.3"), direction_char=None, a1_is_alt=None)
    assert r["orientation"] == "unresolved" and r["beta"] == 0.2 and r["eaf"] == 0.3


def test_cohort_row_found_indel_reported_in_another_form():
    r = _cohort(_cohort_rec(effect="TA", other="T", beta="0.2", eaf="0.3"), marker="1:300:AT:A")
    assert r["orientation"] == "flipped" and r["beta"] == pytest.approx(-0.2)   # TA is the longer = REF


def test_cohort_row_na_values_are_none():
    r = _cohort(_cohort_rec(beta="NA", se="", pvalue="NA", eaf="nan", info="NA", n_cas="NA", n_con="", rsid="NA"))
    for k in ("beta", "se", "ci_low", "ci_high", "or", "or_ci_low", "or_ci_high", "pvalue_str", "log10p", "eaf",
              "info", "n_cas", "n_con", "rsid"):
        assert r[k] is None, k
    assert r["status"] == "found" and r["orientation"] == "as_reported"
    assert _cohort(_cohort_rec(rsid=""))["rsid"] is None


def test_cohort_row_numbers_are_finite_or_none():
    r = _cohort(_cohort_rec(beta="1000", se="1000", eaf="inf"))
    assert r["or"] is None and r["or_ci_high"] is None and r["eaf"] is None


@pytest.mark.parametrize("status, error", [("absent", None), ("unavailable", None), ("error", "boom")])
def test_cohort_row_absent_and_unavailable_have_no_values(status, error):
    r = cohort_row(_meta(), None, marker="6:100:A:T", status=status, direction_char=None, a1_is_alt=None,
                   munge_changed=False, error=error)
    assert list(r) == COHORT_KEYS
    assert r["status"] == status and all(r[k] is None for k in VALUE_KEYS)
    assert (r["file_id"], r["cohort"], r["dataset"], r["ancestry"], r["sex"]) == ("f1", "C1", "D1", "EUR", "All")
    assert (r["cases"], r["controls"]) == (100, 200)
    assert r["in_meta"] is False and r["weight_pct"] is None and r["munge_changed_since_run"] is False
    assert r["warnings"] == ([error] if error else [])


def test_cohort_row_non_found_ignores_a_record():
    r = cohort_row(_meta(), _cohort_rec(), marker="6:100:A:T", status="unavailable", direction_char="+",
                   a1_is_alt=True, munge_changed=False)
    assert r["status"] == "unavailable" and r["orientation"] is None and all(r[k] is None for k in VALUE_KEYS)


@pytest.mark.parametrize("char, in_meta", [("+", True), ("-", True), ("0", True), ("?", False), (None, False)])
def test_cohort_row_in_meta_from_direction_char(char, in_meta):
    assert _cohort(direction_char=char)["in_meta"] is in_meta
    absent = cohort_row(_meta(), None, marker="6:100:A:T", status="absent", direction_char=char,
                        a1_is_alt=True, munge_changed=False)
    assert absent["in_meta"] is in_meta


def test_cohort_row_munge_changed_is_recorded_and_warned():
    r = _cohort(munge_changed=True)
    assert r["munge_changed_since_run"] is True and len(r["warnings"]) == 1


def test_cohort_row_runs_the_row_warnings():
    r = _cohort(_cohort_rec(beta="-0.1"), direction_char="+", a1_is_alt=True)     # sign disagreement
    assert len(r["warnings"]) == 1
    r = _cohort(direction_char="?")                                                # found, not in the meta
    assert len(r["warnings"]) == 1
    r = cohort_row(_meta(), None, marker="6:100:A:T", status="absent", direction_char="+", a1_is_alt=True,
                   munge_changed=False)                                            # in the meta, absent
    assert len(r["warnings"]) == 1
    r = cohort_row(_meta(), None, marker="6:100:A:T", status="error", direction_char="+", a1_is_alt=True,
                   munge_changed=False, error="boom")
    assert r["warnings"] == ["boom"]


# ---- add_weights ---------------------------------------------------------------------------------

def _w(se, in_meta=True, status="found"):
    return {"status": status, "in_meta": in_meta, "se": se, "weight_pct": 99.0}


def test_add_weights_in_meta_found_only():
    rows = [_w(0.1), _w(0.2), _w(0.1, in_meta=False), _w(0.0), _w(None), _w(0.1, status="absent"), _w(-0.1)]
    add_weights(rows)
    assert rows[0]["weight_pct"] == pytest.approx(80.0) and rows[1]["weight_pct"] == pytest.approx(20.0)
    assert [r["weight_pct"] for r in rows[2:]] == [None] * 5


def test_add_weights_sum_to_one_hundred_and_no_eligible_rows():
    rows = [_w(0.1), _w(0.3), _w(0.7)]
    add_weights(rows)
    assert sum(r["weight_pct"] for r in rows) == pytest.approx(100.0)
    rows = [_w(0.1, in_meta=False), _w(0.2, status="error")]
    add_weights(rows)
    assert [r["weight_pct"] for r in rows] == [None, None]
    add_weights([])


def test_add_weights_tiny_or_huge_se_is_not_a_crash():
    rows = [_w(1e-200), _w(1e200), _w(0.1)]
    add_weights(rows)
    assert rows[0]["weight_pct"] is None and rows[1]["weight_pct"] is None and rows[2]["weight_pct"] == 100.0


def test_add_weights_huge_precision_does_not_overflow():
    rows = [_w(5e-154), _w(0.1)]                 # precision 4e306: 100.0 * p would overflow to inf
    add_weights(rows)
    weights = [r["weight_pct"] for r in rows]
    assert all(w is not None and math.isfinite(w) for w in weights)
    assert sum(weights) == pytest.approx(100.0)
    assert weights[0] == pytest.approx(100.0) and 0 < weights[1] < 1e-300


def test_add_weights_on_real_rows():
    rows = [_cohort(_cohort_rec(se="0.1")), _cohort(_cohort_rec(se="0.2")), _cohort(direction_char="?")]
    add_weights(rows)
    assert [r["weight_pct"] for r in rows] == [pytest.approx(80.0), pytest.approx(20.0), None]


# ---- row_warnings --------------------------------------------------------------------------------

def _row(**over):
    row = {"status": "found", "orientation": "as_reported", "beta": 0.1, "in_meta": True,
           "munge_changed_since_run": False, "warnings": []}
    row.update(over)
    return row


def test_row_warnings_sign_disagreement():
    row = _row(beta=-0.1)
    out = row_warnings(row, direction_char="+", a1_is_alt=True)
    assert len(out) == 1 and row["warnings"] == out and "sign of" in out[0]


def test_row_warnings_sign_agreement_is_quiet():
    assert row_warnings(_row(beta=0.1), direction_char="+", a1_is_alt=True) == []
    assert row_warnings(_row(beta=-0.1), direction_char="-", a1_is_alt=True) == []


def test_row_warnings_sign_when_allele1_is_ref_expects_the_opposite():
    # Allele1 = REF and its sign is "+": the ALT-oriented beta should be negative
    assert row_warnings(_row(beta=-0.1), direction_char="+", a1_is_alt=False) == []
    assert row_warnings(_row(beta=0.1), direction_char="-", a1_is_alt=False) == []
    assert len(row_warnings(_row(beta=0.1), direction_char="+", a1_is_alt=False)) == 1
    assert len(row_warnings(_row(beta=-0.1), direction_char="-", a1_is_alt=False)) == 1


@pytest.mark.parametrize("over, char, a1", [
    ({"orientation": "unresolved", "beta": -0.1}, "+", True),     # cohort orientation unknown
    ({"beta": -0.1}, "+", None),                                  # pooled orientation unknown
    ({"beta": -0.1}, "?", True),
    ({"beta": -0.1}, "0", True),
    ({"beta": -0.1}, None, True),
    ({"beta": None}, "+", True),
    ({"beta": 0.0}, "+", True),
    ({"beta": -0.1, "status": "absent"}, "+", True),
])
def test_row_warnings_sign_check_skipped(over, char, a1):
    row = _row(**over)
    out = row_warnings(row, direction_char=char, a1_is_alt=a1)
    assert not any("sign of" in w for w in out)


def test_row_warnings_found_not_in_meta():
    row = _row(in_meta=False)
    out = row_warnings(row, direction_char="?", a1_is_alt=True)
    assert len(out) == 1 and "not part of the meta-analysis" in out[0]
    assert row_warnings(_row(in_meta=True), direction_char="+", a1_is_alt=True) == []


def test_row_warnings_in_meta_but_absent():
    row = _row(status="absent", beta=None, orientation=None)
    out = row_warnings(row, direction_char="+", a1_is_alt=True)
    assert len(out) == 1 and "not found in the cohort" in out[0]
    assert row_warnings(_row(status="absent", in_meta=False, beta=None), direction_char="?", a1_is_alt=True) == []


def test_row_warnings_munge_changed():
    out = row_warnings(_row(munge_changed_since_run=True), direction_char="+", a1_is_alt=True)
    assert len(out) == 1 and "changed" in out[0]


def test_row_warnings_one_message_per_condition_and_keeps_existing():
    row = _row(beta=-0.1, munge_changed_since_run=True, warnings=["boom"])
    out = row_warnings(row, direction_char="+", a1_is_alt=True)
    assert out is row["warnings"] and len(out) == 3 and out[0] == "boom"
    assert len(set(out)) == 3


def test_row_warnings_twice_does_not_duplicate():
    row = _row(beta=-0.1, munge_changed_since_run=True)
    row_warnings(row, direction_char="+", a1_is_alt=True)
    assert len(row_warnings(row, direction_char="+", a1_is_alt=True)) == 2


# ---- TSV -----------------------------------------------------------------------------------------

def _result(groups=None, marker="6:31274954:T:A"):
    chrom, pos, ref, alt = marker.split(":")
    return {"variant": {"chrom": chrom, "pos": int(pos), "ref": ref, "alt": alt, "marker": marker,
                        "effect_allele": alt},
            "groups": groups if groups is not None else [], "warnings": []}


def _group(pheno="PSOR", run_id="r1", ancestry="EUR", sex="All", pooled=None, cohorts=()):
    return {"run": {"id": run_id, "phenotype": pheno, "ancestry": ancestry, "sex": sex,
                    "label": f"{pheno} {ancestry} {sex}", "created_at": "2026-01-01T00:00:00"},
            "pooled": pooled, "cohorts": list(cohorts)}


def _lines(tsv):
    assert tsv.endswith("\n") and not tsv.endswith("\n\n")
    return [dict(zip(TSV_COLUMNS, line.split("\t"))) for line in tsv[:-1].split("\n")[1:]]


def test_tsv_columns():
    assert TSV_COLUMNS == [
        "row_type", "run_id", "phenotype", "ancestry", "sex", "run_label", "marker", "effect_allele",
        "other_allele", "file_id", "cohort", "dataset", "cohort_ancestry", "cohort_sex", "cases", "controls",
        "status", "orientation", "beta", "se", "ci_low", "ci_high", "or", "or_ci_low", "or_ci_high",
        "pvalue_str", "log10p", "freq", "info", "in_meta", "weight_pct", "i2", "het_chisq", "het_df", "het_p",
        "direction", "n_cohorts", "rsid", "munge_changed_since_run", "warnings"]


def test_to_tsv_header_and_na():
    pooled = pooled_row(_pos_rec("6:31274954:T:A", freq1="NA"), "6:31274954:T:A")
    tsv = to_tsv(_result([_group(pooled=pooled)]))
    lines = tsv.split("\n")
    assert lines[0] == "\t".join(TSV_COLUMNS) and tsv.endswith("\n") and len(lines) == 3 and lines[2] == ""
    assert len(lines[1].split("\t")) == len(TSV_COLUMNS)
    line = _lines(tsv)[0]
    assert line["freq"] == "NA" and line["file_id"] == "NA"


def test_to_tsv_empty_result_is_just_the_header():
    assert to_tsv(_result([])) == "\t".join(TSV_COLUMNS) + "\n"


def test_to_tsv_pooled_line():
    marker = "6:31274954:T:A"
    pooled = pooled_row(_pos_rec(marker, allele1="t", allele2="a", effect="0.2", pvalue="4.63e-667"), marker)
    (line,) = _lines(to_tsv(_result([_group(pooled=pooled)])))
    assert (line["row_type"], line["run_id"], line["phenotype"], line["ancestry"], line["sex"]) == \
        ("pooled", "r1", "PSOR", "EUR", "All")
    assert (line["run_label"], line["marker"], line["effect_allele"], line["other_allele"]) == \
        ("PSOR EUR All", marker, "A", "T")
    assert (line["cases"], line["controls"], line["orientation"]) == ("300", "900", "flipped")
    assert line["beta"] == "-0.2" and line["freq"] == str(1.0 - 0.3)
    assert line["pvalue_str"] == "4.63e-667" and float(line["log10p"]) == pytest.approx(-666.3344, abs=1e-3)
    assert (line["i2"], line["het_chisq"], line["het_df"], line["het_p"]) == ("12.5", "1.2", "1", "0.27")
    assert (line["direction"], line["n_cohorts"]) == ("++", "2")
    for k in ("file_id", "cohort", "dataset", "cohort_ancestry", "cohort_sex", "info", "rsid",
              "munge_changed_since_run", "status", "in_meta", "weight_pct", "warnings"):
        assert line[k] == "NA", k


def test_to_tsv_cohort_line():
    marker = "6:31274954:T:A"
    row = cohort_row(_meta(ancestry="AFR", sex="F"), _cohort_rec(effect="A", other="T", beta="0.1", eaf="0.25"),
                     marker=marker, status="found", direction_char="+", a1_is_alt=True, munge_changed=True)
    row["weight_pct"] = 55.5
    (line,) = _lines(to_tsv(_result([_group(pheno="PSOR", ancestry="EUR", sex="All", cohorts=[row])])))
    assert (line["row_type"], line["run_id"], line["ancestry"], line["sex"]) == ("cohort", "r1", "EUR", "All")
    assert (line["marker"], line["effect_allele"], line["other_allele"]) == (marker, "A", "T")
    assert (line["file_id"], line["cohort"], line["dataset"]) == ("f1", "C1", "D1")
    assert (line["cohort_ancestry"], line["cohort_sex"], line["cases"], line["controls"]) == \
        ("AFR", "F", "100", "200")
    assert (line["status"], line["orientation"], line["freq"], line["info"]) == \
        ("found", "as_reported", "0.25", "0.95")
    assert (line["beta"], line["se"], line["rsid"]) == ("0.1", "0.05", "rs1")
    assert line["in_meta"] == "TRUE" and line["weight_pct"] == "55.5" and line["munge_changed_since_run"] == "TRUE"
    for k in ("i2", "het_chisq", "het_df", "het_p", "direction", "n_cohorts"):
        assert line[k] == "NA", k
    assert line["warnings"] == "; ".join(row["warnings"]) and "changed" in line["warnings"]


def test_to_tsv_cohort_line_flipped_reports_alt_beta_and_freq():
    marker = "6:31274954:T:A"
    row = cohort_row(_meta(), _cohort_rec(effect="T", other="A", beta="0.1", eaf="0.25"), marker=marker,
                     status="found", direction_char="+", a1_is_alt=False, munge_changed=False)
    (line,) = _lines(to_tsv(_result([_group(cohorts=[row])])))
    assert (line["orientation"], line["beta"], line["freq"]) == ("flipped", "-0.1", "0.75")
    assert line["warnings"] == "NA"      # Allele1 = REF with "+" means ALT is negative: agrees


def test_to_tsv_flipped_frequency_has_no_float_noise():
    marker = "6:31274954:T:A"
    pooled = pooled_row(_pos_rec(marker, allele1="t", allele2="a", freq1="0.8"), marker)
    row = cohort_row(_meta(), _cohort_rec(effect="T", other="A", eaf="0.8"), marker=marker, status="found",
                     direction_char="+", a1_is_alt=False, munge_changed=False)
    lines = _lines(to_tsv(_result([_group(pooled=pooled, cohorts=[row])])))
    assert [ln["row_type"] for ln in lines] == ["pooled", "cohort"]
    assert [ln["freq"] for ln in lines] == ["0.2", "0.2"]


def test_to_tsv_bools_na_and_warnings_join():
    marker = "6:31274954:T:A"
    absent = cohort_row(_meta(file_id="f2"), None, marker=marker, status="absent", direction_char="+",
                        a1_is_alt=True, munge_changed=True)
    quiet = cohort_row(_meta(file_id="f3"), None, marker=marker, status="unavailable", direction_char=None,
                       a1_is_alt=None, munge_changed=False)
    lines = _lines(to_tsv(_result([_group(cohorts=[absent, quiet])])))
    assert [ln["file_id"] for ln in lines] == ["f2", "f3"]
    assert lines[0]["in_meta"] == "TRUE" and lines[1]["in_meta"] == "FALSE"
    assert lines[0]["munge_changed_since_run"] == "TRUE" and lines[1]["munge_changed_since_run"] == "FALSE"
    assert lines[0]["status"] == "absent" and lines[0]["orientation"] == "NA" and lines[0]["beta"] == "NA"
    assert len(absent["warnings"]) == 2 and lines[0]["warnings"] == "; ".join(absent["warnings"])
    assert lines[1]["warnings"] == "NA" and lines[1]["weight_pct"] == "NA"


def test_to_tsv_line_order_is_group_by_group_pooled_first():
    marker = "6:31274954:T:A"
    pooled = pooled_row(_pos_rec(marker), marker)

    def cr(fid):
        return cohort_row(_meta(file_id=fid), _cohort_rec(), marker=marker, status="found", direction_char="+",
                          a1_is_alt=True, munge_changed=False)

    groups = [_group(run_id="r1", pooled=pooled, cohorts=[cr("a"), cr("b")]),
              _group(run_id="r2", pheno="T2D", pooled=None, cohorts=[cr("a")]),
              _group(run_id="r3", pooled=pooled, cohorts=[])]
    lines = _lines(to_tsv(_result(groups)))
    assert [(ln["run_id"], ln["row_type"], ln["file_id"]) for ln in lines] == [
        ("r1", "pooled", "NA"), ("r1", "cohort", "a"), ("r1", "cohort", "b"),
        ("r2", "cohort", "a"), ("r3", "pooled", "NA")]
    assert lines[3]["phenotype"] == "T2D" and lines[3]["run_label"] == "T2D EUR All"


def test_to_tsv_floats_are_shortest_round_trip():
    marker = "6:31274954:T:A"
    pooled = pooled_row(_pos_rec(marker, effect="0.30000000000000004", stderr="1e-05", freq1="0.1"), marker)
    (line,) = _lines(to_tsv(_result([_group(pooled=pooled)])))
    assert line["beta"] == "0.30000000000000004" and line["se"] == "1e-05" and line["freq"] == "0.1"


def test_to_tsv_text_cannot_break_the_layout():
    marker = "6:31274954:T:A"
    row = cohort_row(_meta(cohort="a\tb\nc"), None, marker=marker, status="error", direction_char=None,
                     a1_is_alt=None, munge_changed=False, error="bad\tvalue\r\nhere")
    tsv = to_tsv(_result([_group(cohorts=[row])]))
    (line,) = _lines(tsv)
    assert len(tsv.split("\n")) == 3 and line["cohort"] == "a b c" and line["warnings"] == "bad value  here"


# ---- tsv_filename --------------------------------------------------------------------------------

def test_tsv_filename_single_and_multi_phenotype():
    one = _result([_group(pheno="PSOR"), _group(pheno="PSOR", run_id="r2")])
    assert tsv_filename(one) == "forest_PSOR_6_31274954_T_A.tsv"
    many = _result([_group(pheno="PSOR"), _group(pheno="T2D", run_id="r2")])
    assert tsv_filename(many) == "forest_multi_6_31274954_T_A.tsv"


def test_tsv_filename_no_groups_is_multi_and_uses_marker_alleles():
    assert tsv_filename(_result([], marker="X:50:G:GT")) == "forest_multi_X_50_G_GT.tsv"


def test_tsv_filename_is_header_safe():
    name = tsv_filename(_result([_group(pheno='a b/"c\r\n')]))
    assert name == "forest_a_b__c___6_31274954_T_A.tsv"
