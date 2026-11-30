"""End to end with the real MR-MEGA and fixP.r. Runs only where both are installed, i.e. inside the worker image:

    docker run --rm -v "$PWD/tests:/app/tests:ro" --entrypoint sh sgc-gwas-mrmega:dev \
        -c "pip install -q pytest && cd /app && python -m pytest --noconftest -q tests/sgc_mrmega/test_mrmega_e2e.py"

Everything else in this package is tested against fake tools, so this is the one place the real log, stdout and
result formats meet our parsers. The image has no sgc_munge, numpy or pandas: only the stdlib is used here."""
import gzip
import heapq
import json
import random
import shutil
from datetime import datetime
from pathlib import Path

import pytest

from sgc_mrmega.convert import MUNGED_COLUMNS
from sgc_mrmega.manifest import build_manifest, make_test_id
from sgc_mrmega.options import parse_options
from sgc_mrmega.run_mrmega import run

pytestmark = pytest.mark.skipif(shutil.which("MR-MEGA") is None or shutil.which("Rscript") is None,
                                reason="needs the real MR-MEGA and Rscript on PATH (they are in the worker image)")

BUCKET = "reg-bucket"
ANCESTRIES = ("EUR", "EAS", "SAS", "MID", "AFR", "AMR")
N_CHROMS, PER_CHROM = 22, 68                 # 1,496 markers
EAF_SHIFTS = (-0.06, -0.03, 0.0, 0.03, 0.06, 0.09)   # one per cohort
# Shifts alone put the cohorts on a single line, and MR-MEGA's PC1 and PC2 then come out at ~1e-4 and ~1e-8 (noise,
# with absurd beta_2 and beta_3 estimates). A small per-cohort, per-marker jitter gives it three real axes.
EAF_JITTER = 0.03
SIGNAL_BETA = 0.3
N_SIGNALS = 5                                # the first marker of chromosomes 1-5


def _marker(chrom: int, k: int) -> str:
    """Each marker is 1.1 Mb after the last, so every one falls in its own 1 Mb bin."""
    return f"{chrom}:{1_000_000 + k * 1_100_000}:A:G"


def _write_munged(path: Path, rows: list[dict]) -> None:
    """A gzipped munged TSV; a column a row does not give is NA (P-value and RSID never matter to MR-MEGA)."""
    path.parent.mkdir(parents=True, exist_ok=True)
    columns = MUNGED_COLUMNS + ("P-value", "RSID")
    with gzip.open(path, "wt") as f:
        f.write("\t".join(columns) + "\n")
        for row in rows:
            f.write("\t".join(str(row.get(c, "NA")) for c in columns) + "\n")


def _cohort_rows(rng: random.Random, base_eaf: dict[str, float], shift: float) -> list[dict]:
    rows = []
    for chrom in range(1, N_CHROMS + 1):
        for k in range(PER_CHROM):
            snp = _marker(chrom, k)
            signal = k == 0 and chrom <= N_SIGNALS
            eaf = min(0.98, max(0.02, base_eaf[snp] + shift + rng.gauss(0, EAF_JITTER)))
            rows.append({"SNP_ID": snp, "Chromosome": chrom, "Position": 1_000_000 + k * 1_100_000,
                         "Effect_allele": "G", "Non-effect_allele": "A",
                         "Beta": SIGNAL_BETA if signal else round(rng.gauss(0, 0.02), 5), "SE": 0.02,
                         "Effect_AF": round(eaf, 4), "Imp_Quality": 0.9, "N_CAS": 1000, "N_CON": 2000})
    return rows


def _synthetic_manifest(s3_dir: Path) -> dict:
    """Six cohorts of the same 1,496 markers, written under s3_dir/BUCKET/<key>, and the manifest for them."""
    rng = random.Random(42)
    base_eaf = {_marker(c, k): rng.uniform(0.1, 0.9) for c in range(1, N_CHROMS + 1) for k in range(PER_CHROM)}
    shifts = rng.sample(EAF_SHIFTS, len(ANCESTRIES))
    files = []
    for i, (ancestry, shift) in enumerate(zip(ANCESTRIES, shifts)):
        key = f"munge/f{i}/standardised.tsv.gz"
        _write_munged(s3_dir / BUCKET / key, _cohort_rows(rng, base_eaf, shift))
        files.append({"file_id": f"f{i}", "dataset": f"DS{i}", "cohort": f"cohort{i}", "ancestry": ancestry,
                      "cases": 1000, "controls": 2000, "munge_s3_key": key, "munge_maf_min": 0.01,
                      "munge_info_min": 0.4, "munge_n_out": N_CHROMS * PER_CHROM})
    return build_manifest(
        test_id=make_test_id("E2E", datetime(2026, 12, 1, 9, 5, 7), "a1b2"), phenotype="E2E", bucket=BUCKET,
        source_db="synthetic", created_by="pytest", git_sha="e2e", created_at=datetime(2026, 12, 1, 9, 5, 7),
        options=parse_options({}), files=files, skipped=[])


def _top_markers(result_gz: Path, n: int) -> tuple[list[str], set[str]]:
    """The result's header, and the n MarkerNames with the smallest P.value_association."""
    with gzip.open(result_gz, "rt") as f:
        header = f.readline().rstrip("\n").split("\t")
        marker, p = header.index("MarkerName"), header.index("P.value_association")
        pairs = ((float(fields[p]), fields[marker]) for fields in (line.split("\t") for line in f)
                 if fields[p] != "NA")
        return header, {name for _, name in heapq.nsmallest(n, pairs)}


def test_real_mrmega_and_fixp(tmp_path):
    s3, out = tmp_path / "s3", tmp_path / "out"
    out.mkdir()
    manifest = _synthetic_manifest(s3)

    def fetch(key, local_path):
        shutil.copy(s3 / BUCKET / key, local_path)

    def upload(local_path, name):
        shutil.copy(local_path, out / name)

    def delete(name):
        (out / name).unlink()

    summary = run(manifest, fetch=fetch, upload=upload, delete=delete, work_dir=str(tmp_path / "w"), workers=2)

    assert summary["status"] == "SUCCEEDED" and summary["n_files"] == 6
    assert json.loads((out / "summary.json").read_text()) == summary
    results = summary["results"]
    assert results["ncohort_hist"][">=6"] == N_CHROMS * PER_CHROM and results["n_analysed"] >= 1400
    assert len(summary["files"]) == 6 and all(len(f["pcs"]) == 3 for f in summary["files"])
    assert results["fixp_check"]["max_rel_diff_raw_p_gt_1e-12"] < 1e-4   # MR-MEGA prints 6 significant digits

    header, top5 = _top_markers(out / "mrmega.result.gz", N_SIGNALS)
    assert "P.value_association" in header
    assert top5 == {_marker(chrom, 0) for chrom in range(1, N_SIGNALS + 1)}
