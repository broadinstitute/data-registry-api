from decimal import Decimal

from sgc_mrmega.manifest import FILE_KEYS
from sgc_mrmega.select import ANCESTRIES, select_inputs, skip_reason


def _row(n, **overrides):
    row = {"file_id": f"f{n}", "dataset": f"DS{n}", "cohort_id": f"c{n}", "cohort": f"Cohort {n}",
           "ancestry": "EUR", "sex": "All", "genome_build": "GRCh38", "ignore_reason": None,
           "munge_s3_key": f"sgc/munge/f{n}/standardised.tsv.gz", "munge_has_eaf": 1,
           "munge_maf_min": 0.005, "munge_info_min": 0.3, "munge_n_out": 1000, "cases": 10, "controls": 20}
    return {**row, **overrides}


def test_ancestries():
    assert ANCESTRIES == ("EUR", "EAS", "SAS", "MID", "AFR", "AMR")


def test_only_six_ancestries_and_sex_all():
    rows = [_row(1, ancestry="Combined"), _row(2, sex="Male"), _row(3), _row(4, sex=None), _row(5, ancestry="Other")]
    files, skipped = select_inputs(rows)
    assert [f["file_id"] for f in files] == ["f3"]
    assert skipped == []


def test_skip_reasons():
    rows = [_row(1, genome_build="GRCh37"), _row(2, ignore_reason="dup cohort"),
            _row(3, munge_s3_key=None), _row(4, munge_has_eaf=0)]
    files, skipped = select_inputs(rows)
    assert files == []
    assert [s["reason"] for s in skipped] == ["genome build 'GRCh37' is not GRCh38",
                                              "on MA ignore list: dup cohort", "not munged", "munged file has no EAF"]
    assert skipped[0] == {"file_id": "f1", "dataset": "DS1", "cohort": "Cohort 1", "ancestry": "EUR",
                          "reason": "genome build 'GRCh37' is not GRCh38"}


def test_skip_reason_order_and_none_cases():
    assert skip_reason(_row(1)) is None
    # The first failing check wins: build, then ignore list, then munge, then EAF.
    assert skip_reason(_row(1, genome_build=None, ignore_reason="x", munge_s3_key=None, munge_has_eaf=0)) \
        == "genome build None is not GRCh38"
    assert skip_reason(_row(1, ignore_reason="x", munge_s3_key=None, munge_has_eaf=0)) == "on MA ignore list: x"
    assert skip_reason(_row(1, munge_s3_key=None, munge_has_eaf=0)) == "not munged"
    assert skip_reason(_row(1, munge_has_eaf=None)) == "munged file has no EAF"
    # A free-text build that mentions 38 counts as GRCh38, as it does for the METAL meta-analysis.
    assert skip_reason(_row(1, genome_build="liftover to GRCh38")) is None


def test_one_file_per_cohort_per_ancestry():
    rows = [_row(1, cohort_id="shared"), _row(2, cohort_id="shared"), _row(3, cohort_id="solo")]
    files, skipped = select_inputs(rows)
    assert [f["file_id"] for f in files] == ["f3"]
    assert skipped == [{"file_id": f"f{n}", "dataset": f"DS{n}", "cohort": f"Cohort {n}", "ancestry": "EUR",
                        "reason": "cohort has 2 eligible EUR files; none chosen"} for n in (1, 2)]


def test_same_cohort_in_two_ancestries_is_not_ambiguous():
    rows = [_row(1, cohort_id="shared"), _row(2, cohort_id="shared", ancestry="AFR")]
    files, skipped = select_inputs(rows)
    assert [f["file_id"] for f in files] == ["f1", "f2"]
    assert skipped == []


def test_ambiguity_ignores_ineligible_rows_of_the_cohort():
    rows = [_row(1, cohort_id="shared"), _row(2, cohort_id="shared", genome_build="GRCh37"),
            _row(3, cohort_id="shared", sex="Male")]
    files, skipped = select_inputs(rows)
    assert [f["file_id"] for f in files] == ["f1"]
    assert [(s["file_id"], s["reason"]) for s in skipped] == [("f2", "genome build 'GRCh37' is not GRCh38")]


def test_order_and_keys():
    rows = [_row(1, ancestry="AFR"), _row(2, ancestry="SAS"), _row(3, dataset="B"), _row(4, dataset="A"),
            _row(6, dataset="A", file_id="f10"), _row(5, dataset="A", file_id="f09")]
    files, _ = select_inputs(rows)
    assert [f["ancestry"] for f in files] == ["EUR", "EUR", "EUR", "EUR", "SAS", "AFR"]
    assert [(f["dataset"], f["file_id"]) for f in files[:4]] == [("A", "f09"), ("A", "f10"), ("A", "f4"), ("B", "f3")]
    assert all(tuple(f) == FILE_KEYS for f in files)


def test_file_values_are_coerced():
    row = _row(1, cases=Decimal("12"), controls=Decimal("34"), munge_maf_min=Decimal("0.01"),
               munge_info_min=Decimal("0.4"), munge_n_out=Decimal("5000"), munge_has_eaf=True,
               s3_path="ignored", column_mapping={})
    (file,), _ = select_inputs([row])
    assert file == {"file_id": "f1", "dataset": "DS1", "cohort": "Cohort 1", "ancestry": "EUR", "cases": 12,
                    "controls": 34, "munge_s3_key": "sgc/munge/f1/standardised.tsv.gz", "munge_maf_min": 0.01,
                    "munge_info_min": 0.4, "munge_n_out": 5000}
    assert type(file["cases"]) is int and type(file["controls"]) is int and type(file["munge_n_out"]) is int
    assert type(file["munge_maf_min"]) is float and type(file["munge_info_min"]) is float


def test_missing_counts_stay_none():
    (file,), _ = select_inputs([_row(1, cases=None, controls=None, munge_n_out=None)])
    assert (file["cases"], file["controls"], file["munge_n_out"]) == (None, None, None)
