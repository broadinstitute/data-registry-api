import gzip
import os
import struct

import pysam

from sgc_munge.munge import OUTPUT_COLUMNS


def _lines(rows: list[dict]):
    yield "\t".join(OUTPUT_COLUMNS) + "\n"
    for row in rows:
        yield "\t".join(str(row.get(c, "NA")) for c in OUTPUT_COLUMNS) + "\n"


def write_munged(path: str, rows: list[dict]) -> str:
    """Write a gzipped TSV in the munge output format; missing keys become NA."""
    with gzip.open(path, "wt") as fh:
        fh.writelines(_lines(rows))
    return path


def write_munged_bgzf(path: str, rows: list[dict]) -> str:
    """Like write_munged, but BGZF (a gzip member per <= 64 KB block, as munge writes since 1.2)."""
    plain = path + ".plain"
    with open(plain, "w") as fh:
        fh.writelines(_lines(rows))
    pysam.tabix_compress(plain, path, force=True)
    os.remove(plain)
    return path


def bgzf_block_count(path: str) -> int:
    """The BGZF blocks of `path` that hold data (the empty end-of-file marker block is not counted)."""
    count = 0
    with open(path, "rb") as fh:
        while header := fh.read(18):
            assert header[:4] == b"\x1f\x8b\x08\x04" and header[12:14] == b"BC", "not a BGZF block"
            block_size = struct.unpack("<H", header[16:18])[0] + 1       # the whole block, header included
            rest = fh.read(block_size - 18)
            count += struct.unpack("<I", rest[-4:])[0] > 0               # ISIZE: the block's uncompressed length
    return count
