"""BGZF + tabix helpers shared by the SGC workers (munge, METAL) and the API.

The workers write position-sorted BGZF files with a tabix index beside them;
the forest-plot lookup reads one variant per file with fetch_region()."""
import os
from typing import List

import pysam

# htslib prints the URL it fails to open to stderr, and that is a presigned one (credentials in the
# query string) when the forest lookup reads from S3. Failures still raise; only the print stops.
pysam.set_verbosity(0)

# The order contigs are written in. Anything else sorts after these, by name.
CANONICAL_CONTIGS: List[str] = [str(i) for i in range(1, 23)] + ["X", "Y"]

_CANONICAL_INDEX = {c: i for i, c in enumerate(CANONICAL_CONTIGS)}


def contig_rank(chrom: str) -> tuple:
    """Sort key: canonical contigs first (1..22, X, Y), then anything else by name."""
    idx = _CANONICAL_INDEX.get(chrom)
    if idx is not None:
        return (0, idx, "")
    return (1, 0, chrom)


def sort_by_position(lines: List[str], pos_col: int) -> None:
    """Stable in-place sort of tab-separated lines, numerically on the 1-based
    column `pos_col`."""
    lines.sort(key=lambda line: int(line.split("\t")[pos_col - 1]))


def _remove_quietly(path: str) -> None:
    try:
        os.remove(path)
    except FileNotFoundError:
        pass


def bgzip_and_index(plain_path: str, gz_path: str, *, seq_col: int, pos_col: int) -> str:
    """BGZF-compress a sorted plain TSV (one header line) to `gz_path`, build
    its tabix index at `gz_path + ".tbi"`, delete the plain file and return
    the index path. Columns are 1-based. On failure neither the .gz nor the
    .tbi is left behind, and the plain file is kept.

    Raises ValueError when htslib refuses the input as unsorted."""
    if not gz_path.endswith(".gz"):
        # pysam.tabix_index would compress again and index the wrong file.
        raise ValueError(f"gz_path must end in .gz: {gz_path}")
    tbi_path = gz_path + ".tbi"
    try:
        pysam.tabix_compress(plain_path, gz_path, force=True)
        pysam.tabix_index(
            gz_path,
            seq_col=seq_col - 1,
            start_col=pos_col - 1,
            end_col=pos_col - 1,
            line_skip=1,
            zerobased=False,
            force=True,
        )
    except OSError as e:
        _remove_quietly(gz_path)
        _remove_quietly(tbi_path)
        if isinstance(e, FileNotFoundError):
            raise
        raise ValueError(
            f"cannot index {plain_path}: input is not sorted by position "
            f"(or has an unparseable position column): {e}"
        ) from e
    except BaseException:
        _remove_quietly(gz_path)
        _remove_quietly(tbi_path)
        raise
    os.remove(plain_path)
    return tbi_path


def fetch_region(data_uri: str, index_path: str, chrom: str, start: int, end: int) -> List[List[str]]:
    """Rows of a tabix-indexed file overlapping the 1-based inclusive range
    chrom:start-end, split on tabs. `data_uri` may be a local path or an https
    URL; `index_path` must be a LOCAL path (htslib caches a remote index into
    the process cwd by basename, which collides across same-named files).
    A contig the index doesn't know returns []."""
    tbx = pysam.TabixFile(data_uri, index=index_path)
    try:
        if chrom not in tbx.contigs:
            return []
        return [row.split("\t") for row in tbx.fetch(chrom, max(start - 1, 0), end)]
    finally:
        tbx.close()
