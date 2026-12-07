import gzip
import os
import subprocess
import sys
from pathlib import Path

import pytest

from sgc_ma.indexed import (
    CANONICAL_CONTIGS,
    bgzip_and_index,
    contig_rank,
    fetch_region,
    sort_by_position,
)


def _write_round_trip_fixture(tmp_path):
    plain = tmp_path / "t.tsv"
    plain.write_text("ID\tChr\tPos\n1:5:A:G\t1\t5\n1:9:C:T\t1\t9\n")
    gz = tmp_path / "t.tsv.gz"
    tbi = bgzip_and_index(str(plain), str(gz), seq_col=2, pos_col=3)
    return plain, gz, tbi


def test_canonical_contigs():
    assert CANONICAL_CONTIGS == [str(i) for i in range(1, 23)] + ["X", "Y"]


def test_contig_rank_orders_canonical_then_others():
    assert sorted(["X", "2", "10", "1", "Y", "MT"], key=contig_rank) == ["1", "2", "10", "X", "Y", "MT"]


def test_contig_rank_orders_non_canonical_by_name():
    assert sorted(["MT", "GL000", "5", "HLA"], key=contig_rank) == ["5", "GL000", "HLA", "MT"]


def test_sort_by_position_is_stable_and_numeric():
    lines = ["a\t1\t10", "b\t1\t9", "c\t1\t10"]
    sort_by_position(lines, pos_col=3)
    assert lines == ["b\t1\t9", "a\t1\t10", "c\t1\t10"]


def test_bgzip_and_index_round_trip(tmp_path):  # header kept, plain removed, region fetch works
    plain, gz, tbi = _write_round_trip_fixture(tmp_path)
    assert tbi == str(tmp_path / "t.tsv.gz.tbi") and not plain.exists()
    assert os.path.exists(tbi)
    assert gzip.open(tmp_path / "t.tsv.gz", "rt").readline() == "ID\tChr\tPos\n"
    assert fetch_region(str(tmp_path / "t.tsv.gz"), tbi, "1", 5, 5) == [["1:5:A:G", "1", "5"]]
    assert [r[0] for r in fetch_region(str(tmp_path / "t.tsv.gz"), tbi, "1", 1, 100)] == ["1:5:A:G", "1:9:C:T"]


def test_bgzip_and_index_rejects_unsorted(tmp_path):
    plain = tmp_path / "u.tsv"
    plain.write_text("h\tc\tp\nx\t1\t9\ny\t1\t5\n")
    with pytest.raises(ValueError, match="not sorted"):
        bgzip_and_index(str(plain), str(tmp_path / "u.tsv.gz"), seq_col=2, pos_col=3)


def test_bgzip_and_index_leaves_no_half_written_outputs_on_failure(tmp_path):
    plain = tmp_path / "u.tsv"
    plain.write_text("h\tc\tp\nx\t1\t9\ny\t1\t5\n")
    gz = tmp_path / "u.tsv.gz"
    with pytest.raises(ValueError):
        bgzip_and_index(str(plain), str(gz), seq_col=2, pos_col=3)
    assert not gz.exists()
    assert not (tmp_path / "u.tsv.gz.tbi").exists()
    assert plain.exists()  # input is only removed on success


def test_bgzip_and_index_other_columns(tmp_path):
    # METAL layout: seq col 1, pos col 2
    plain = tmp_path / "m.tsv"
    plain.write_text("Chromosome\tPosition\tMarkerName\n2\t100\ta\n2\t200\tb\n10\t50\tc\n")
    tbi = bgzip_and_index(str(plain), str(tmp_path / "m.tsv.gz"), seq_col=1, pos_col=2)
    assert fetch_region(str(tmp_path / "m.tsv.gz"), tbi, "2", 150, 250) == [["2", "200", "b"]]
    assert fetch_region(str(tmp_path / "m.tsv.gz"), tbi, "10", 1, 100) == [["10", "50", "c"]]


def test_fetch_region_unknown_contig_returns_empty(tmp_path):
    _, gz, tbi = _write_round_trip_fixture(tmp_path)
    assert fetch_region(str(gz), tbi, "Y", 1, 1000) == []


def test_fetch_region_no_rows_in_known_contig_window_returns_empty(tmp_path):
    _, gz, tbi = _write_round_trip_fixture(tmp_path)
    assert fetch_region(str(gz), tbi, "1", 6, 8) == []


def test_bgzip_and_index_requires_gz_suffix(tmp_path):
    plain = tmp_path / "t.tsv"
    plain.write_text("h\tc\tp\nx\t1\t5\n")
    with pytest.raises(ValueError, match=r"\.gz"):
        bgzip_and_index(str(plain), str(tmp_path / "t.bgz"), seq_col=2, pos_col=3)
    assert plain.exists()


def test_htslib_does_not_print_the_url_it_fails_to_open(tmp_path):
    """The forest lookup opens a presigned URL; htslib's own stderr report of a failed open names it,
    query string and all. A fresh process, as the import is what silences htslib."""
    tbi = tmp_path / "x.tbi"
    tbi.write_bytes(b"not read: the open fails first")
    code = ("import sys\n"
            "from sgc_ma.indexed import fetch_region\n"
            "try:\n"
            "    fetch_region('http://127.0.0.1:1/x.tsv.gz?X-Amz-Security-Token=SECRET', sys.argv[1], '1', 1, 1)\n"
            "except Exception as e:\n"
            "    print(type(e).__name__)\n")
    proc = subprocess.run([sys.executable, "-c", code, str(tbi)], capture_output=True, text=True, timeout=60,
                          cwd=Path(__file__).resolve().parents[2])
    assert proc.stdout.strip() == "OSError"
    assert proc.stderr == ""
