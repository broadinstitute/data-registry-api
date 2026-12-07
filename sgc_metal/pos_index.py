"""Position-sorted, tabix-indexed copy of METAL's results, for forest-plot lookups.

metal.tbl.gz is sorted by marker name, so a variant cannot be found in it without a full scan.
write_pos_index() writes metal.pos.tsv.gz beside it: the same rows, ordered by contig (1..22, X, Y,
then anything else by name) and position, with `Chromosome` and `Position` prepended, BGZF-compressed
and indexed (tabix: seq col 1, pos col 2, skip 1 header line). metal.tbl.gz itself is not changed.

The .tbl is about 5 GB uncompressed, so nothing here loads it: rows are streamed into a keyed
scratch file, sorted on disk by coreutils sort, and streamed out again."""
import gzip
import os
import shutil
import subprocess
import tempfile

from sgc_ma import indexed
from sgc_metal.tbl import TBL_COLUMNS, parse_marker

POS_COLUMNS = ["Chromosome", "Position", *TBL_COLUMNS]
FOREST_INDEX_NAME = "metal.pos.tsv.gz"

# Non-canonical contigs (munge only emits 1-22, X, Y) share this rank, which sorts after every
# canonical one; sort then orders them by name, as indexed.contig_rank does.
_OTHER_RANK = len(indexed.CANONICAL_CONTIGS)
_CANONICAL_RANK = {c: i for i, c in enumerate(indexed.CANONICAL_CONTIGS)}
_SORT_MEMORY = "1G"


def _keyed_lines(tbl_path: str, keyed_path: str) -> None:
    """Copy the data rows of a .tbl as `rank \\t chrom \\t pos \\t <original line>` lines.
    Raises ValueError when the header is not TBL_COLUMNS or a MarkerName is not chrom:pos:ref:alt."""
    opener = gzip.open if tbl_path.endswith(".gz") else open
    with opener(tbl_path, "rt") as fin, open(keyed_path, "w") as fout:
        header = fin.readline().rstrip("\r\n").split("\t")
        if header != TBL_COLUMNS:
            raise ValueError(f"unexpected .tbl header: {header}")
        for line in fin:
            line = line.rstrip("\r\n")
            if not line:
                continue
            marker = line.split("\t", 1)[0]
            try:
                chrom, pos, _, _ = parse_marker(marker)
            except ValueError as e:
                raise ValueError(f"unparseable MarkerName {marker!r} (want chrom:pos:ref:alt)") from e
            fout.write(f"{_CANONICAL_RANK.get(chrom, _OTHER_RANK)}\t{chrom}\t{pos}\t{line}\n")


def _sort_keyed(keyed_path: str, sorted_path: str, scratch_dir: str) -> None:
    # Numeric rank, then contig name (only matters among non-canonical contigs), then numeric
    # position. C locale so names compare bytewise like Python str does for the ASCII contig names;
    # whole-line comparison breaks ties, so the order does not depend on METAL's.
    cmd = ["sort", "-t", "\t", "-k1,1n", "-k2,2", "-k3,3n", "-S", _SORT_MEMORY, "-T", scratch_dir,
           "-o", sorted_path, keyed_path]
    proc = subprocess.run(cmd, env={**os.environ, "LC_ALL": "C"}, capture_output=True)
    if proc.returncode != 0:
        stderr = (proc.stderr or b"").decode("utf-8", "replace").strip()
        raise RuntimeError(f"sort failed (exit {proc.returncode}): {stderr}")


def _write_plain(sorted_path: str, plain_path: str) -> None:
    """Header plus the sorted rows, minus the rank/chrom/pos keys, with Chromosome and Position
    prepended."""
    with open(sorted_path) as fin, open(plain_path, "w") as fout:
        fout.write("\t".join(POS_COLUMNS) + "\n")
        for line in fin:
            _, chrom, pos, rest = line.split("\t", 3)
            fout.write(f"{chrom}\t{pos}\t{rest}")


def write_pos_index(tbl_path: str, out_dir: str, tmp_dir: str) -> tuple[str, str]:
    """Write out_dir/metal.pos.tsv.gz and its .tbi from a plain or .gz METAL .tbl, and return
    (data_path, tbi_path). Every output row is [chrom, str(pos), *original fields]. Raises ValueError
    for a .tbl whose header is not TBL_COLUMNS or whose MarkerName is not chrom:pos:ref:alt, and
    RuntimeError when sort fails. Scratch files (a few copies of the table at the peak) go under
    tmp_dir and are removed whether or not this succeeds; out_dir only ever gets the two outputs."""
    os.makedirs(out_dir, exist_ok=True)
    data_path = os.path.join(out_dir, FOREST_INDEX_NAME)
    scratch = tempfile.mkdtemp(prefix="pos_index_", dir=tmp_dir)
    try:
        keyed = os.path.join(scratch, "keyed.tsv")
        sorted_ = os.path.join(scratch, "sorted.tsv")
        plain = os.path.join(scratch, "metal.pos.tsv")
        _keyed_lines(tbl_path, keyed)
        _sort_keyed(keyed, sorted_, scratch)
        os.remove(keyed)
        _write_plain(sorted_, plain)
        os.remove(sorted_)
        tbi_path = indexed.bgzip_and_index(plain, data_path, seq_col=1, pos_col=2)
    finally:
        shutil.rmtree(scratch, ignore_errors=True)
    return data_path, tbi_path
