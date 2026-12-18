import csv

import pandas as pd
import pytest

from sgc_metal.overlap import (OVERLAP_TBL_COLUMNS, OVERLAP_VS_MAIN_COLUMNS, compare_with_main,
                               parse_overlap_log)
from sgc_metal.tbl import TOP_LOCI_COLUMNS

LOG = """## Set default weight to 6400.00 ...
###########################################################################
## Processing file '../work/A_f1.tsv.gz'
## WARNING: No 'DONTUSECOLUMN' column found -- using DEFAULTWEIGHT = 6400
## Processed 60000 markers ...

## Set default weight to 4800.00 ...
###########################################################################
## Processing file '../work/B_f2.tsv.gz'
## WARNING: No 'DONTUSECOLUMN' column found -- using DEFAULTWEIGHT = 4800
## Samples overlap for 30000 marker(s) with 11000<=WEIGHT<12000: 0.4000000000
## Samples overlap for 10000 marker(s) with 4000<=WEIGHT<5000: 0.2000000000
## Processed 60000 markers ...

###########################################################################
## Executing meta-analysis ...
## Processing file 'not/a/first/read.tsv.gz'
"""

TBL_ROWS = [
    ["1:100:A:G", "a", "g", "17470.32", "-9.500", "10991.67", "2.1e-21", "--", "10", "20"],     # Allele1 is REF
    ["2:100:A:G", "g", "a", "17470.32", "-6.000", "10991.67", "6.41e-4346", "--", "10", "20"],  # Allele1 is ALT
    ["3:100:A:G", "a", "g", "6400.00", "7.000", "6400.00", "2.6e-12", "+?", "5", "10"],         # one cohort
    ["4:100:A:G", "a", "g", "17470.32", "0.500", "10991.67", "0.62", "+-", "10", "20"],
]


def _tbl(path, rows, columns=OVERLAP_TBL_COLUMNS):
    path.write_text("\t".join(columns) + "\n" + "".join("\t".join(r) + "\n" for r in rows))
    return str(path)


def _lead(chrom, pos, beta, se, pvalue_str):
    return {"chromosome": chrom, "position": pos, "ref": "A", "alt": "G", "allele1": "A", "allele2": "G",
            "freq1": 0.3, "beta": beta, "se": se, "pvalue": 1e-20, "n_cohorts": 2, "dir_concordance": 1.0,
            "i2": 0.0, "orientation": "alt", "pvalue_str": pvalue_str, "log10p": -20.0}


def _top_loci(path, leads):
    pd.DataFrame(leads, columns=TOP_LOCI_COLUMNS).to_csv(path, sep="\t", index=False)
    return str(path)


def _rows(path):
    with open(path) as fh:
        return list(csv.DictReader(fh, delimiter="\t"))


def test_parse_overlap_log_aggregates_bins_per_input(tmp_path):
    (tmp_path / "metal.log").write_text(LOG)
    got = parse_overlap_log(str(tmp_path / "metal.log"))
    assert list(got) == ["../work/A_f1.tsv.gz", "../work/B_f2.tsv.gz"]
    assert got["../work/A_f1.tsv.gz"] == {"n_bins": 0, "n_null_markers": 0, "rho_mean": None, "rho_max": None,
                                          "rho_max_n_markers": None}
    b = got["../work/B_f2.tsv.gz"]
    assert b["n_bins"] == 2 and b["n_null_markers"] == 40000
    assert b["rho_mean"] == pytest.approx(0.35) and b["rho_max"] == pytest.approx(0.4)
    assert b["rho_max_n_markers"] == 30000


def test_parse_overlap_log_reports_the_markers_behind_rho_max(tmp_path):
    (tmp_path / "metal.log").write_text(
        "## Processing file 'a.tsv.gz'\n"
        "## Processing file 'b.tsv.gz'\n"
        "## Samples overlap for 2 marker(s) with 7000<=WEIGHT<8000: 0.9728218222\n"
        "## Samples overlap for 1 marker(s) with 8000<=WEIGHT<9000: 0.9948379813\n"
        "## Samples overlap for 9000 marker(s) with 11000<=WEIGHT<12000: 0.0500000000\n"
        "## Processing file 'c.tsv.gz'\n"
        "## Samples overlap for 3 marker(s) with 9000<=WEIGHT<10000: 0.3000000000\n"
        "## Samples overlap for 500 marker(s) with 10000<=WEIGHT<11000: 0.3000000000\n"
        "## Samples overlap for 7 marker(s) with 11000<=WEIGHT<12000: 0.3000000000\n"
        "## Samples overlap for 2000 marker(s) with 12000<=WEIGHT<13000: 0.1000000000\n")
    got = parse_overlap_log(str(tmp_path / "metal.log"))
    assert got["a.tsv.gz"]["rho_max"] is None and got["a.tsv.gz"]["rho_max_n_markers"] is None
    b = got["b.tsv.gz"]                         # the maximum is a one-marker bin's
    assert b["rho_max"] == pytest.approx(0.9948379813) and b["rho_max_n_markers"] == 1
    assert b["n_bins"] == 3 and b["n_null_markers"] == 9003 and b["rho_mean"] < 0.06
    c = got["c.tsv.gz"]                         # three bins tie for the maximum: the largest count of the three
    assert c["rho_max"] == pytest.approx(0.3) and c["rho_max_n_markers"] == 500
    assert list(c) == ["n_bins", "n_null_markers", "rho_mean", "rho_max", "rho_max_n_markers"]


def test_compare_with_main(tmp_path):
    leads = [_lead("1", 100, 0.5, 0.05, "1e-25"), _lead("2", 100, -0.4, 0.05, "1e-15"),
             _lead("9", 5, 0.3, 0.05, "2e-9")]          # 9:5:A:G is not in the sensitivity table
    out = tmp_path / "overlap_vs_main.tsv"
    stats = compare_with_main(_tbl(tmp_path / "o.tbl", TBL_ROWS), _top_loci(tmp_path / "top_loci.tsv", leads),
                              str(out))
    assert stats["n_variants"] == 4 and stats["n_variants_2plus"] == 3 and stats["n_genome_wide_sig"] == 2
    assert stats["lambda_gc"] > 0
    assert stats["n_leads_compared"] == 2 and stats["n_leads_missing"] == 1
    assert out.read_text().splitlines()[0].split("\t") == OVERLAP_VS_MAIN_COLUMNS
    r1, r2, r9 = _rows(out)
    assert (r1["chromosome"], r1["position"], r1["ref"], r1["alt"], r1["orientation"]) == ("1", "100", "A", "G", "alt")
    assert float(r1["main_zscore"]) == pytest.approx(10.0) and r1["main_pvalue"] == "1e-25"
    assert float(r1["overlap_zscore"]) == pytest.approx(9.5)       # Allele1 is REF: flipped to ALT
    assert float(r1["overlap_n"]) == pytest.approx(10991.67) and float(r1["overlap_weight"]) == pytest.approx(17470.32)
    assert r1["overlap_direction"] == "++" and r1["overlap_n_cohorts"] == "2"   # METAL's "--", flipped with the Z
    assert float(r2["overlap_zscore"]) == pytest.approx(-6.0)      # Allele1 is ALT: as printed
    assert r2["overlap_direction"] == "--"                         # as printed too
    assert r2["overlap_pvalue"] == "6.41e-4346"                    # METAL's string, below double range
    assert all(r9[c] == "NA" for c in OVERLAP_VS_MAIN_COLUMNS if c.startswith("overlap_"))
    assert float(r9["main_beta"]) == pytest.approx(0.3)


def test_compare_with_main_without_leads_writes_header_only(tmp_path):
    out = tmp_path / "overlap_vs_main.tsv"
    stats = compare_with_main(_tbl(tmp_path / "o.tbl", TBL_ROWS[3:]), _top_loci(tmp_path / "top_loci.tsv", []),
                              str(out))
    assert out.read_text().splitlines() == ["\t".join(OVERLAP_VS_MAIN_COLUMNS)]
    assert stats["n_leads_compared"] == 0 and stats["n_leads_missing"] == 0 and stats["n_genome_wide_sig"] == 0


def test_compare_with_main_all_single_cohort_rows_has_no_lambda(tmp_path):
    stats = compare_with_main(_tbl(tmp_path / "o.tbl", TBL_ROWS[2:3]), _top_loci(tmp_path / "top_loci.tsv", []),
                              str(tmp_path / "out.tsv"))
    assert stats["n_variants"] == 1 and stats["n_variants_2plus"] == 0 and stats["lambda_gc"] is None


def test_compare_with_main_rejects_another_table(tmp_path):
    with pytest.raises(ValueError, match="unexpected"):
        compare_with_main(_tbl(tmp_path / "o.tbl", [], columns=["MarkerName", "Allele1"]),
                          _top_loci(tmp_path / "top_loci.tsv", []), str(tmp_path / "out.tsv"))


def test_parse_overlap_log_rejects_an_unparsable_overlap_line(tmp_path):
    (tmp_path / "metal.log").write_text(
        "## Processing file 'b.tsv.gz'\n## Samples overlap for 10 marker(s) with 0<=WEIGHT<1000: nan\n")
    with pytest.raises(ValueError, match="Samples overlap for 10 marker"):
        parse_overlap_log(str(tmp_path / "metal.log"))


def test_compare_with_main_rejects_a_truncated_row(tmp_path):
    tbl = _tbl(tmp_path / "o.tbl", [TBL_ROWS[0], TBL_ROWS[1][:5]])
    with pytest.raises(ValueError, match="short overlap .tbl row"):
        compare_with_main(tbl, _top_loci(tmp_path / "top_loci.tsv", []), str(tmp_path / "out.tsv"))


def test_compare_with_main_rejects_top_loci_missing_a_column(tmp_path):
    top = tmp_path / "top_loci.tsv"
    pd.DataFrame([_lead("1", 100, 0.5, 0.05, "1e-25")], columns=TOP_LOCI_COLUMNS).drop(columns="se").to_csv(
        top, sep="\t", index=False)
    with pytest.raises(ValueError, match="unexpected top_loci.tsv header"):
        compare_with_main(_tbl(tmp_path / "o.tbl", TBL_ROWS), str(top), str(tmp_path / "out.tsv"))


def test_compare_with_main_zero_se_lead_has_no_main_zscore(tmp_path):
    out = tmp_path / "out.tsv"
    top = _top_loci(tmp_path / "top_loci.tsv", [_lead("1", 100, 0.5, 0.0, "1e-25")])
    compare_with_main(_tbl(tmp_path / "o.tbl", TBL_ROWS), top, str(out))
    (r1,) = _rows(out)
    assert r1["main_zscore"] == "NA" and r1["main_se"] == "0.0" and r1["main_beta"] == "0.5"
    assert float(r1["overlap_zscore"]) == pytest.approx(9.5) and r1["overlap_direction"] == "++"   # both flipped


def _compare_one(tmp_path, tbl_row, **lead):
    """compare_with_main over one sensitivity row and a lead (REF A, ALT G) for the same marker; the output row."""
    chrom, pos = tbl_row[0].split(":")[:2]
    out = tmp_path / "out.tsv"
    compare_with_main(_tbl(tmp_path / "o.tbl", [tbl_row]),
                      _top_loci(tmp_path / "top_loci.tsv", [{**_lead(chrom, pos, 0.5, 0.05, "1e-25"), **lead}]),
                      str(out))
    (row,) = _rows(out)
    return row


@pytest.mark.parametrize("zscore", ["0.000", "-0.000"])
def test_compare_with_main_flips_the_direction_of_a_zero_zscore(tmp_path, zscore):
    # Allele1 is REF: + and - are swapped even though the Z has no sign to flip; "?" is kept
    r = _compare_one(tmp_path, ["5:100:A:G", "a", "g", "6400.00", zscore, "6400.00", "1", "+-?", "5", "10"])
    assert r["overlap_direction"] == "-+?" and r["overlap_zscore"] == "0.0" and r["overlap_n_cohorts"] == "2"


def test_compare_with_main_writes_a_negative_zero_zscore_as_zero(tmp_path):
    # Allele1 is ALT: nothing is flipped, and METAL's -0.000 is still written 0.0
    r = _compare_one(tmp_path, ["5:100:A:G", "g", "a", "6400.00", "-0.000", "6400.00", "1", "+-", "5", "10"])
    assert r["overlap_zscore"] == "0.0" and r["overlap_direction"] == "+-"


def test_compare_with_main_leaves_an_unresolved_row_as_metal_printed_it(tmp_path):
    # Allele1/Allele2 match neither REF/ALT order: the Z and the direction both stay for METAL's Allele1
    r = _compare_one(tmp_path, ["5:100:A:G", "c", "t", "6400.00", "-3.000", "6400.00", "0.0027", "-+-", "5", "10"],
                     orientation="unresolved")
    assert r["orientation"] == "unresolved"
    assert float(r["overlap_zscore"]) == -3.0 and r["overlap_direction"] == "-+-" and r["overlap_n_cohorts"] == "3"
