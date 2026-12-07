import gzip
import os
import subprocess

import pytest

from sgc_ma import indexed
from sgc_metal import pos_index
from sgc_metal.pos_index import FOREST_INDEX_NAME, POS_COLUMNS, write_pos_index
from sgc_metal.tbl import TBL_COLUMNS

MARKERS = ["2:5:A:G", "1:100:C:T", "X:3:G:A", "1:20:A:AT", "10:1:G:C"]
SORTED_MARKERS = ["1:20:A:AT", "1:100:C:T", "2:5:A:G", "10:1:G:C", "X:3:G:A"]


def _row(marker):
    # a distinct value per marker in every column so a misaligned row cannot pass
    return [marker] + [f"{c}-{marker}" for c in TBL_COLUMNS[1:]]


def _write_tbl(path, markers, header=None):
    text = "\t".join(header or TBL_COLUMNS) + "\n" + "".join("\t".join(_row(m)) + "\n" for m in markers)
    if str(path).endswith(".gz"):
        with gzip.open(path, "wt") as fh:
            fh.write(text)
    else:
        path.write_text(text)
    return path


def _read(data):
    with gzip.open(data, "rt") as fh:
        return [line.rstrip("\n").split("\t") for line in fh]


def _write(tmp_path, markers, name="m.tbl"):
    tmp = tmp_path / "tmp"
    tmp.mkdir(exist_ok=True)
    tbl = _write_tbl(tmp_path / name, markers)
    return write_pos_index(str(tbl), str(tmp_path / "o"), str(tmp))


def test_constants():
    assert POS_COLUMNS == ["Chromosome", "Position", *TBL_COLUMNS]
    assert FOREST_INDEX_NAME == "metal.pos.tsv.gz"


def test_write_pos_index_sorts_and_prepends_position(tmp_path):
    data, tbi = _write(tmp_path, MARKERS)
    assert data == str(tmp_path / "o" / FOREST_INDEX_NAME) and tbi == data + ".tbi"
    rows = _read(data)
    assert rows[0] == POS_COLUMNS
    assert [r[2] for r in rows[1:]] == SORTED_MARKERS
    assert all(r[0:2] == [r[2].split(":")[0], r[2].split(":")[1]] for r in rows[1:])
    assert all(r[2:] == _row(r[2]) for r in rows[1:])  # original fields untouched, in order
    assert indexed.fetch_region(data, tbi, "1", 100, 100)[0][2] == "1:100:C:T"
    assert indexed.fetch_region(data, tbi, "X", 3, 3)[0][2:] == _row("X:3:G:A")


def test_write_pos_index_reads_gz_input(tmp_path):
    data, tbi = _write(tmp_path, MARKERS, name="metal.tbl.gz")
    rows = _read(data)
    assert rows[0] == POS_COLUMNS
    assert [r[2] for r in rows[1:]] == SORTED_MARKERS
    assert indexed.fetch_region(data, tbi, "2", 5, 5)[0][2] == "2:5:A:G"


def test_write_pos_index_rejects_wrong_header(tmp_path):
    tmp = tmp_path / "tmp"
    tmp.mkdir()
    tbl = _write_tbl(tmp_path / "m.tbl", MARKERS, header=["MarkerName", "Allele1"])
    with pytest.raises(ValueError, match="header"):
        write_pos_index(str(tbl), str(tmp_path / "o"), str(tmp))
    assert os.listdir(tmp) == []
    assert not os.path.exists(tmp_path / "o" / FOREST_INDEX_NAME)


def test_write_pos_index_keeps_every_row_at_a_shared_position(tmp_path):
    # multi-allelic sites and a SNV + indel at one position all stay, ordered by their line
    markers = ["1:100:A:T", "1:100:A:G", "1:100:A:AT", "1:99:C:G"]
    data, tbi = _write(tmp_path, markers)
    assert [r[2] for r in _read(data)[1:]] == ["1:99:C:G", "1:100:A:AT", "1:100:A:G", "1:100:A:T"]
    assert sorted(r[2] for r in indexed.fetch_region(data, tbi, "1", 100, 100)) == sorted(markers[:3])


def test_write_pos_index_orders_contigs_like_contig_rank(tmp_path):
    # canonical contigs in 1..22, X, Y order; anything else after them, by name then position,
    # and every contig contiguous
    markers = ["GL000:5:A:C", "Y:1:A:C", "HLA:9:A:C", "22:7:A:C", "GL000:2:A:C", "2:1:A:C", "X:4:A:C", "1:3:A:C",
               "10:2:A:C", "MT:1:A:C", "9:2:A:C"]
    data, tbi = _write(tmp_path, markers)
    chroms = [r[0] for r in _read(data)[1:]]
    expected = sorted({m.split(":")[0] for m in markers}, key=indexed.contig_rank)
    assert [c for i, c in enumerate(chroms) if i == 0 or c != chroms[i - 1]] == expected  # contiguous, ranked
    assert expected == ["1", "2", "9", "10", "22", "X", "Y", "GL000", "HLA", "MT"]
    assert [r[2] for r in _read(data)[1:] if r[0] == "GL000"] == ["GL000:2:A:C", "GL000:5:A:C"]
    assert indexed.fetch_region(data, tbi, "GL000", 5, 5)[0][2] == "GL000:5:A:C"


def test_write_pos_index_header_only_table(tmp_path):
    data, tbi = _write(tmp_path, [])
    assert _read(data) == [POS_COLUMNS]
    assert indexed.fetch_region(data, tbi, "1", 1, 100) == []


def test_write_pos_index_leaves_only_the_two_outputs(tmp_path):
    tmp = tmp_path / "tmp"
    _write(tmp_path, MARKERS)
    assert os.listdir(tmp) == []  # keyed/sorted/plain scratch files are gone
    assert sorted(os.listdir(tmp_path / "o")) == [FOREST_INDEX_NAME, FOREST_INDEX_NAME + ".tbi"]


def test_write_pos_index_sorts_on_disk_with_a_c_locale_sort(tmp_path, monkeypatch):
    calls = []
    real_run = subprocess.run

    def spy(cmd, *a, **kw):
        calls.append((cmd, kw))
        return real_run(cmd, *a, **kw)
    monkeypatch.setattr(pos_index.subprocess, "run", spy)
    _write(tmp_path, MARKERS)
    (cmd, kw), = calls
    assert isinstance(cmd, list) and cmd[0] == "sort" and not kw.get("shell")
    assert kw["env"]["LC_ALL"] == "C"
    assert "-T" in cmd and os.path.dirname(cmd[cmd.index("-T") + 1]) == str(tmp_path / "tmp")


def test_write_pos_index_sort_failure_raises_and_cleans_up(tmp_path, monkeypatch):
    tmp = tmp_path / "tmp"
    tmp.mkdir()
    tbl = _write_tbl(tmp_path / "m.tbl", MARKERS)

    def failing_sort(cmd, *a, **kw):
        return subprocess.CompletedProcess(cmd, 2, stdout=b"", stderr=b"sort: write failed: No space left")
    monkeypatch.setattr(pos_index.subprocess, "run", failing_sort)
    with pytest.raises(RuntimeError, match="sort failed.*No space left"):
        write_pos_index(str(tbl), str(tmp_path / "o"), str(tmp))
    assert os.listdir(tmp) == []
    assert not os.path.exists(tmp_path / "o" / FOREST_INDEX_NAME)
    assert not os.path.exists(tmp_path / "o" / (FOREST_INDEX_NAME + ".tbi"))


def test_write_pos_index_bad_marker_raises_and_cleans_up(tmp_path):
    tmp = tmp_path / "tmp"
    tmp.mkdir()
    tbl = _write_tbl(tmp_path / "m.tbl", ["1:100:A:G", "rs123"])
    with pytest.raises(ValueError, match="rs123"):
        write_pos_index(str(tbl), str(tmp_path / "o"), str(tmp))
    assert os.listdir(tmp) == []
    assert not os.path.exists(tmp_path / "o" / FOREST_INDEX_NAME)
