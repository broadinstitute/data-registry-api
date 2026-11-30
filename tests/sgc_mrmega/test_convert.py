import csv
import gzip
import math

import pytest

from sgc_munge.munge import OUTPUT_COLUMNS
from sgc_mrmega.convert import MUNGED_COLUMNS, ConvertError, convert_file, output_columns
from tests.sgc_metal.fixtures import write_munged

GOOD = {"SNP_ID": "1:100:A:G", "Chromosome": "1", "Position": "100", "Effect_allele": "G",
        "Non-effect_allele": "A", "Beta": "0.123456789012", "SE": "0.0456", "Effect_AF": "0.3",
        "Imp_Quality": "0.95", "N_CAS": "100", "N_CON": "200"}


def _read(path):
    with open(path, newline="") as fh:
        rows = list(csv.reader(fh, delimiter="\t"))
    header = rows[0]
    return header, rows[1:], [dict(zip(header, r)) for r in rows[1:]]


def _convert(tmp_path, rows, mode="qt"):
    src = write_munged(str(tmp_path / "in.tsv.gz"), rows)
    dst = str(tmp_path / "out.tsv")
    return convert_file(src, dst, mode), dst


def test_munged_columns_match_munge_output():
    assert set(MUNGED_COLUMNS) <= set(OUTPUT_COLUMNS)


def test_output_columns_per_mode_and_unknown_mode():
    assert output_columns("qt") == ("MARKERNAME", "EA", "NEA", "EAF", "N", "CHROMOSOME", "POSITION", "INFO",
                                    "BETA", "SE")
    assert output_columns("or") == ("MARKERNAME", "EA", "NEA", "EAF", "N", "CHROMOSOME", "POSITION", "INFO",
                                    "OR", "OR_95L", "OR_95U")
    with pytest.raises(ValueError):
        output_columns("logit")


def test_qt_copies_values_verbatim(tmp_path):
    stats, dst = _convert(tmp_path, [GOOD])
    header, rows, _ = _read(dst)
    assert header == ["MARKERNAME", "EA", "NEA", "EAF", "N", "CHROMOSOME", "POSITION", "INFO", "BETA", "SE"]
    assert rows == [["1:100:A:G", "G", "A", "0.3", "300", "1", "100", "0.95", "0.123456789012", "0.0456"]]
    assert stats == {"rows_in": 1, "rows_out": 1,
                     "dropped": {"bad_eaf": 0, "bad_beta_se": 0, "bad_chrom": 0, "or_overflow": 0}}


def test_output_is_plain_uncompressed_tsv(tmp_path):
    _, dst = _convert(tmp_path, [GOOD])
    with open(dst, "rb") as fh:
        assert fh.read(2) != b"\x1f\x8b"


def test_or_mode_exponentiates(tmp_path):
    _, dst = _convert(tmp_path, [{**GOOD, "Beta": "0.2", "SE": "0.1"}], mode="or")
    header, _, rows = _read(dst)
    assert header == list(output_columns("or"))
    r = rows[0]
    assert math.isclose(float(r["OR"]), math.exp(0.2), rel_tol=1e-12)
    assert math.isclose(float(r["OR_95L"]), math.exp(0.2 - 1.96 * 0.1), rel_tol=1e-12)
    assert math.isclose(float(r["OR_95U"]), math.exp(0.2 + 1.96 * 0.1), rel_tol=1e-12)
    assert r["EAF"] == "0.3"


def test_x_and_y_become_23_and_24(tmp_path):
    _, dst = _convert(tmp_path, [{**GOOD, "Chromosome": "X"}, {**GOOD, "Chromosome": "Y"}])
    _, _, rows = _read(dst)
    assert [r["CHROMOSOME"] for r in rows] == ["23", "24"]


def test_n_sums_available_parts(tmp_path):
    _, dst = _convert(tmp_path, [{**GOOD, "N_CAS": "NA", "N_CON": "200"}, {**GOOD, "N_CAS": "NA", "N_CON": "NA"}])
    _, _, rows = _read(dst)
    assert [r["N"] for r in rows] == ["200", "0"]


def test_info_na_when_imp_quality_missing(tmp_path):
    _, dst = _convert(tmp_path, [{**GOOD, "Imp_Quality": "NA"}])
    _, _, rows = _read(dst)
    assert rows[0]["INFO"] == "NA"


def test_drops_and_counts_bad_rows(tmp_path):
    bad = [{**GOOD, "Effect_AF": "NA"}, {**GOOD, "Effect_AF": "1.5"},
           {**GOOD, "Beta": "nan"}, {**GOOD, "SE": "inf"}, {**GOOD, "SE": "0"},
           {**GOOD, "Chromosome": "MT"}]
    stats, dst = _convert(tmp_path, [GOOD] + bad)
    assert stats == {"rows_in": 7, "rows_out": 1,
                     "dropped": {"bad_eaf": 2, "bad_beta_se": 3, "bad_chrom": 1, "or_overflow": 0}}
    assert len(_read(dst)[1]) == 1


def test_or_overflow_dropped(tmp_path):
    stats, dst = _convert(tmp_path, [{**GOOD, "Beta": "800"}], mode="or")
    assert stats["dropped"]["or_overflow"] == 1 and stats["rows_out"] == 0
    assert _read(dst)[1] == []


def test_or_non_finite_bound_dropped(tmp_path):
    # exp(inf) returns inf rather than raising, so it needs its own guard
    stats, _ = _convert(tmp_path, [{**GOOD, "SE": "1e308"}], mode="or")
    assert stats["dropped"]["or_overflow"] == 1 and stats["rows_out"] == 0


def test_or_underflow_to_zero_dropped(tmp_path):
    # exp(-884) underflows to 0.0 without raising (log(0) is -inf in MR-MEGA); the upper bound stays finite
    stats, dst = _convert(tmp_path, [{**GOOD, "Beta": "-100", "SE": "400"}], mode="or")
    assert stats["dropped"]["or_overflow"] == 1 and stats["rows_out"] == 0
    assert _read(dst)[1] == []


def test_missing_required_column_raises(tmp_path):
    src = str(tmp_path / "in.tsv.gz")
    dst = str(tmp_path / "out.tsv")
    header = [c for c in MUNGED_COLUMNS if c != "Imp_Quality"]
    with gzip.open(src, "wt") as fh:
        fh.write("\t".join(header) + "\n")
        fh.write("\t".join("1" for _ in header) + "\n")
    with pytest.raises(ConvertError, match="Imp_Quality") as e:
        convert_file(src, dst, "qt")
    assert src in str(e.value)
    assert not (tmp_path / "out.tsv").exists()
