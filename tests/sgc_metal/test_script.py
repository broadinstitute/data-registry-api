import pytest

from sgc_metal.script import (cohort_weights, effective_n, outfile_prefix, render_overlap_script, render_script,
                              tbl_path)

EXPECTED = """SCHEME STDERR
AVERAGEFREQ ON
MINMAXFREQ ON
CUSTOMVARIABLE Ncases
CUSTOMVARIABLE Ncontrols
MARKER SNP_ID
ALLELE Effect_allele Non-effect_allele
EFFECT Beta
STDERR SE
PVALUE P-value
FREQLABEL Effect_AF
LABEL Ncases AS N_CAS
LABEL Ncontrols AS N_CON
PROCESS work/A_f1.tsv.gz
PROCESS work/B_f2.tsv.gz
OUTFILE PSOR_Combined_All_ .tbl
ANALYZE HETEROGENEITY
QUIT
"""


def test_render_script_byte_exact():
    assert render_script(["work/A_f1.tsv.gz", "work/B_f2.tsv.gz"], outfile_prefix("PSOR", "Combined", "All")) == EXPECTED


def test_tbl_path():
    assert tbl_path("/w", "PSOR_Combined_All_") == "/w/PSOR_Combined_All_1.tbl"


def test_render_script_without_heterogeneity_byte_exact():
    # the frequency pass: plain ANALYZE (one read pass instead of two)
    expected = EXPECTED.replace("ANALYZE HETEROGENEITY\n", "ANALYZE\n")
    assert expected != EXPECTED
    assert render_script(["work/A_f1.tsv.gz", "work/B_f2.tsv.gz"], outfile_prefix("PSOR", "Combined", "All"),
                         heterogeneity=False) == expected
    assert render_script(["work/A_f1.tsv.gz", "work/B_f2.tsv.gz"], outfile_prefix("PSOR", "Combined", "All"),
                         heterogeneity=True) == EXPECTED


def test_outfile_prefix_sanitises_dirty_inputs():
    # a space would split METAL's OUTFILE arguments; a slash would point into a directory
    assert outfile_prefix("T2D adj/BMI", "EUR (UKB)", "All") == "T2D_adj_BMI_EUR__UKB__All_"
    assert outfile_prefix("PSOR.v2", "Combined", "Fe-male") == "PSOR.v2_Combined_Fe-male_"


EXPECTED_OVERLAP = """SCHEME SAMPLESIZE
OVERLAP ON
WEIGHTLABEL DONTUSECOLUMN
CUSTOMVARIABLE Ncases
CUSTOMVARIABLE Ncontrols
MARKER SNP_ID
ALLELE Effect_allele Non-effect_allele
EFFECT Beta
PVALUE P-value
LABEL Ncases AS N_CAS
LABEL Ncontrols AS N_CON
DEFAULTWEIGHT 6400.00
PROCESS work/A_f1.tsv.gz
DEFAULTWEIGHT 1951.22
PROCESS work/B_f2.tsv.gz
OUTFILE PSOR_Combined_All_overlap_ .tbl
ANALYZE
QUIT
"""


def test_render_overlap_script_byte_exact():
    assert render_overlap_script(["work/A_f1.tsv.gz", "work/B_f2.tsv.gz"], [6400.0, 1951.22],
                                 outfile_prefix("PSOR", "Combined", "All") + "overlap_") == EXPECTED_OVERLAP


def test_render_overlap_script_needs_one_weight_per_input():
    with pytest.raises(ValueError):
        render_overlap_script(["a.tsv.gz", "b.tsv.gz"], [1.0], "p_")


def test_effective_n():
    assert effective_n(2000, 8000) == pytest.approx(6400.0)
    assert effective_n(500, 20000) == pytest.approx(1951.2195, abs=1e-4)


@pytest.mark.parametrize("cases,controls", [(None, 100), (100, None), (0, 100), (100, 0), (-5, 100),
                                            (float("nan"), 100)])
def test_effective_n_needs_positive_counts(cases, controls):
    assert effective_n(cases, controls) is None


def test_cohort_weights_rounds_and_names_the_cohort_without_counts():
    used = [{"dataset": "A", "cases": 2000, "controls": 8000}, {"dataset": "C", "cases": 500, "controls": 20000}]
    assert cohort_weights(used) == [6400.0, 1951.22]
    with pytest.raises(ValueError, match="cohort B has no positive case and control count"):
        cohort_weights(used[:1] + [{"dataset": "B", "cases": None, "controls": 6000}])
