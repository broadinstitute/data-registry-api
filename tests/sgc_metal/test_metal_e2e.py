import csv
import gzip
import math
import os
import random
import shutil

import pytest

from sgc_metal.script import outfile_prefix, render_script, tbl_path
from sgc_metal.tbl import iter_tbl
from tests.sgc_metal.fixtures import bgzf_block_count, write_munged, write_munged_bgzf

pytestmark = pytest.mark.skipif(
    shutil.which(os.environ.get("METAL_BIN", "metal")) is None,
    reason="metal binary not installed",
)


def _cohort_a():
    return [
        {"SNP_ID": "1:100:A:G", "Chromosome": "1", "Position": 100, "Effect_allele": "G",
         "Non-effect_allele": "A", "Beta": 0.2, "SE": 0.1, "P-value": 0.05, "Effect_AF": 0.3,
         "N_CAS": 100, "N_CON": 200},
        {"SNP_ID": "1:200:C:T", "Chromosome": "1", "Position": 200, "Effect_allele": "T",
         "Non-effect_allele": "C", "Beta": -0.1, "SE": 0.1, "P-value": 0.3, "Effect_AF": 0.4,
         "N_CAS": 100, "N_CON": 200},
    ]


def _cohort_b(na_extras=False):
    rows = [
        {"SNP_ID": "1:100:A:G", "Chromosome": "1", "Position": 100, "Effect_allele": "A",
         "Non-effect_allele": "G", "Beta": -0.2, "SE": 0.1, "P-value": 0.05, "Effect_AF": 0.7,
         "N_CAS": 50, "N_CON": 80},
        {"SNP_ID": "1:300:G:A", "Chromosome": "1", "Position": 300, "Effect_allele": "A",
         "Non-effect_allele": "G", "Beta": 0.3, "SE": 0.1, "P-value": 0.01, "Effect_AF": 0.2,
         "N_CAS": 50, "N_CON": 80},
    ]
    if na_extras:
        for r in rows:
            for k in ("Effect_AF", "N_CAS", "N_CON"):
                r[k] = "NA"
    return rows


def _meta_cohort(dataset, file_id, cases, controls, **kw):
    return {"dataset": dataset, "file_id": file_id, "cohort": dataset, "cases": cases, "controls": controls,
            "munge_s3_key": f"k_{file_id}", "munge_n_in": 2, "munge_n_out": 2, "munge_has_eaf": True,
            "munge_maf_min": 0.005, "munge_info_min": 0.3, **kw}


def _row(snp_id, effect_allele, other_allele, beta, se, p, eaf):
    chrom, pos = snp_id.split(":")[:2]
    return {"SNP_ID": snp_id, "Chromosome": chrom, "Position": pos, "Effect_allele": effect_allele,
            "Non-effect_allele": other_allele, "Beta": beta, "SE": se, "P-value": p, "Effect_AF": eaf,
            "N_CAS": 100, "N_CON": 200}


def _run(tmp_path, cohort_b):
    from sgc_metal.run_metal import run_metal_script

    work = tmp_path / "work"
    work.mkdir()
    write_munged(str(work / "A.tsv.gz"), _cohort_a())
    write_munged(str(work / "B.tsv.gz"), cohort_b)
    prefix = outfile_prefix("T", "X", "All")
    script = render_script(["work/A.tsv.gz", "work/B.tsv.gz"], prefix)
    run_metal_script(script, str(tmp_path))
    return {f"{r.chromosome}:{r.position}": r
            for r in iter_tbl(tbl_path(str(tmp_path), prefix))}


N_MANY = 4000     # about 250 KB of text per cohort: several 64 KB BGZF blocks


def _many_rows(n):
    return [_row(f"1:{1000 + i}:A:G", "G", "A", 0.05 + (i % 9) / 100, 0.1, 0.05, 0.3) for i in range(n)]


def _run_many(base, write, n):
    """METAL over two cohorts of n rows each, written by `write`; the .tbl rows by marker, and METAL's own count
    of the rows it processed from each input."""
    from sgc_metal.run_metal import check_metal_output, parse_process_log, run_metal_script

    work = base / "work"
    work.mkdir(parents=True)
    paths = []
    for name in ("A", "B"):
        path = write(str(work / f"{name}.tsv.gz"), _many_rows(n))
        paths.append(f"work/{name}.tsv.gz")
    prefix = outfile_prefix("T", "X", "All")
    log = run_metal_script(render_script(paths, prefix), str(base))
    check_metal_output(log, tbl_path(str(base), prefix), 2)          # METAL used both inputs
    rows = {f"{r.chromosome}:{r.position}": r for r in iter_tbl(tbl_path(str(base), prefix))}
    return rows, parse_process_log(log)


def test_metal_reads_every_row_of_multi_block_bgzf_inputs(tmp_path):
    # Since munge 1.2 METAL's inputs are BGZF: many gzip members, not one. Nothing else shows METAL
    # reads past the first block, so compare its processed and output counts with a plain gzip run.
    plain_rows, plain_stats = _run_many(tmp_path / "plain", write_munged, N_MANY)
    bgzf_rows, bgzf_stats = _run_many(tmp_path / "bgzf", write_munged_bgzf, N_MANY)
    for name in ("A", "B"):
        assert bgzf_block_count(str(tmp_path / "bgzf" / "work" / f"{name}.tsv.gz")) >= 3     # the premise: several blocks
    assert len(plain_rows) == N_MANY and len(bgzf_rows) == N_MANY
    assert set(bgzf_rows) == set(plain_rows) and f"1:{1000 + N_MANY - 1}" in bgzf_rows        # the last block's rows
    assert {p: s["n_markers_processed"] for p, s in bgzf_stats.items()} == \
        {"work/A.tsv.gz": N_MANY, "work/B.tsv.gz": N_MANY} == \
        {p: s["n_markers_processed"] for p, s in plain_stats.items()}
    assert all(r.n_cohorts == 2 and r.ncases == 200 and r.ncontrols == 400 for r in bgzf_rows.values())
    assert all(bgzf_rows[m].effect == plain_rows[m].effect for m in plain_rows)


def test_metal_two_cohorts_direction_and_custom_sums(tmp_path):
    rows = _run(tmp_path, _cohort_b())
    r = rows["1:100"]
    assert r.n_cohorts == 2 and r.dir_concordance == 1.0
    assert r.ncases == 100 + 50 and r.ncontrols == 200 + 80
    effect = -r.effect if r.allele1 == "A" else r.effect
    assert abs(effect - 0.2) < 1e-6
    freq_g = r.freq1 if r.allele1 == "G" else 1 - r.freq1
    assert 0.29 < freq_g < 0.31
    assert rows["1:300"].n_cohorts == 1 and "?" in rows["1:300"].direction


def test_metal_na_frequency_keeps_marker(tmp_path):
    # Cohort B reports no EAF. Alone, METAL would count its NA frequency as 0 (Freq1 0.35 for
    # 1:100); meta_analyze's second, EAF-cohorts-only pass must restore A's 0.30.
    from sgc_metal.run_metal import meta_analyze

    b_rows = _cohort_b()
    for r in b_rows:
        r["Effect_AF"] = "NA"  # counts kept: B still contributes N_CAS/N_CON
    data = {"fa": _cohort_a(), "fb": b_rows}
    cohorts = [_meta_cohort("A", "fa", 100, 200, munge_has_eaf=True),
               _meta_cohort("B", "fb", 50, 80, munge_has_eaf=False)]
    s = meta_analyze(cohorts, lambda co, p: write_munged(p, data[co["file_id"]]), str(tmp_path / "w"),
                     str(tmp_path / "o"), phenotype="T", ancestry="X", sex="All", ignored=[],
                     engine_version="METAL e2e")
    rows = {f"{r.chromosome}:{r.position}": r for r in iter_tbl(str(tmp_path / "o" / "metal.tbl.gz"))}
    r = rows["1:100"]
    freq_g = r.freq1 if r.allele1 == "G" else 1 - r.freq1
    observed = f"freq1={r.freq1!r} (G {freq_g:.4f}) ncases={r.ncases!r} ncontrols={r.ncontrols!r}"
    print(f"METAL NA-handling observed (two-pass): {observed}")
    assert r.n_cohorts == 2, observed
    assert 0.29 < freq_g < 0.31, observed
    assert r.ncases == 150 and r.ncontrols == 280, observed
    assert rows["1:300"].freq1 is None  # B-only marker: no EAF cohort saw it
    assert rows["1:200"].freq1 is not None
    assert s["freq_source"] == "pass2_eaf_cohorts" and s["n_cohorts_with_eaf"] == 1
    # the frequency pass is a plain ANALYZE, which real METAL accepts (Direction width checked)
    assert (tmp_path / "o" / "metal_freq.txt").read_text().endswith(".tbl\nANALYZE\nQUIT\n")
    assert s["metal_runs"]["freq"]["metal_peak_rss_mb"] > 0 and s["metal_runs"]["main"]["metal_elapsed_s"] >= 0


def _no_snp_id(path):
    import gzip
    with gzip.open(path, "wt") as fh:  # munge layout minus the MARKER column
        fh.write("Chromosome\tPosition\tEffect_allele\tNon-effect_allele\tBeta\tSE\tP-value\n")
        fh.write("1\t100\tG\tA\t0.2\t0.1\t0.05\n")


@pytest.mark.parametrize("case", ["missing_marker_column", "missing_file", "unknown_freqlabel"])
def test_metal_exit_zero_dropped_input_is_caught(tmp_path, case):
    # METAL 2020-05-05 exits 0 and still writes .tbl/.tbl.info after skipping an
    # input; check_metal_output must turn that into a MetalError.
    from sgc_metal.run_metal import MetalError, check_metal_output, run_metal_script

    work = tmp_path / "work"
    work.mkdir()
    write_munged(str(work / "A.tsv.gz"), _cohort_a())
    write_munged(str(work / "B.tsv.gz"), _cohort_b())
    paths = ["work/A.tsv.gz", "work/B.tsv.gz", "work/C.tsv.gz"]
    if case == "missing_marker_column":
        _no_snp_id(str(work / "C.tsv.gz"))
    elif case == "unknown_freqlabel":
        # the rejected per-file EAF opt-out: METAL drops the whole file instead
        write_munged(str(work / "C.tsv.gz"), _cohort_a())
    prefix = outfile_prefix("T", "X", "All")
    script = render_script(paths, prefix)
    if case == "unknown_freqlabel":
        script = script.replace("PROCESS work/C.tsv.gz", "FREQLABEL __no_freq__\nPROCESS work/C.tsv.gz")
    log = run_metal_script(script, str(tmp_path))  # exit 0
    assert os.path.exists(tbl_path(str(tmp_path), prefix))
    with pytest.raises(MetalError, match="metal dropped input"):
        check_metal_output(log, tbl_path(str(tmp_path), prefix), len(paths))


def test_metal_all_inputs_used_passes_check(tmp_path):
    from sgc_metal.run_metal import check_metal_output
    _run(tmp_path, _cohort_b())
    prefix = outfile_prefix("T", "X", "All")
    check_metal_output(str(tmp_path / "metal.log"), tbl_path(str(tmp_path), prefix), 2)


def test_metal_top_loci_orientation_underflow_and_allele_mismatch(tmp_path):
    import math

    import pandas as pd

    from sgc_metal.run_metal import meta_analyze

    a = [_row("1:100:A:G", "A", "G", -0.5, 0.05, 1e-20, 0.7),     # first cohort reports REF as effect
         _row("2:200:C:T", "T", "C", 5.0, 0.05, 1e-300, 0.4),     # |z| ~141: p below double range
         _row("2:300:C:T", "T", "C", 4.0, 0.05, 1e-300, 0.4),     # also below range, weaker, same window
         _row("1:300:AT:A", "A", "AT", 0.1, 0.05, 0.05, 0.3),     # deletion in the marker's own form
         _row("3:100:A:G", "G", "A", 0.1, 0.05, 0.05, 0.3)]       # first cohort's effect allele is ALT
    b = [_row("1:100:A:G", "G", "A", 0.5, 0.05, 1e-20, 0.3),
         _row("2:200:C:T", "T", "C", 5.0, 0.05, 1e-300, 0.4),
         _row("2:300:C:T", "T", "C", 4.0, 0.05, 1e-300, 0.4),
         _row("1:300:AT:A", "T", "TA", 0.1, 0.05, 0.05, 0.3),     # same deletion reported as TA/T
         _row("3:100:A:G", "G", "A", 0.1, 0.05, 0.05, 0.3)]
    data = {"fa": a, "fb": b}
    s = meta_analyze([_meta_cohort("A", "fa", 100, 200), _meta_cohort("B", "fb", 100, 200)],
                     lambda co, p: write_munged(p, data[co["file_id"]]), str(tmp_path / "w"), str(tmp_path / "o"),
                     phenotype="T", ancestry="X", sex="All", ignored=[], engine_version="METAL e2e")
    out = tmp_path / "o"
    log = (out / "metal.log").read_text()
    print("METAL log (per-file section):\n" + log[log.index("## Processing file"):log.index("## Set output")])
    print("metal.tbl.info:\n" + (out / "metal.tbl.info").read_text())

    rows = {f"{r.chromosome}:{r.position}": r for r in iter_tbl(str(out / "metal.tbl.gz"))}
    assert rows["1:100"].allele1 == "A"  # REF, as the first cohort reported it
    # METAL sorts each marker's alleles (despite .tbl.info's "first allele ... in the first file"):
    # the first cohort's effect allele was G, METAL's Allele1 is still A = REF
    assert (rows["3:100"].allele1, rows["3:100"].allele2) == ("A", "G") and abs(rows["3:100"].effect + 0.1) < 1e-6
    assert rows["2:200"].pvalue_str.endswith("e-4346") and rows["2:200"].log10p < -4000
    assert rows["1:300"].n_cohorts == 1  # B's TA/T row was dropped by METAL

    top = pd.read_csv(out / "top_loci.tsv", sep="\t", dtype={"chromosome": str, "pvalue_str": str})
    print(top.to_string())
    assert [(c, p) for c, p in zip(top["chromosome"], top["position"])] == [("2", 200), ("1", 100)]
    assert top.iloc[0]["pvalue_str"] == rows["2:200"].pvalue_str and top.iloc[0]["log10p"] < rows["2:300"].log10p
    assert top.iloc[0]["pvalue"] > 0 and math.isfinite(s["meta_lambda_gc"])
    lead = top.iloc[1]
    assert lead["orientation"] == "alt" and abs(lead["beta"] - 0.5) < 1e-6  # effect of ALT G, not of A
    assert 0.29 < lead["freq1"] < 0.31  # frequency of G
    assert s["n_genome_wide_sig"] == 3 and s["n_top_loci"] == 2

    per = {c["dataset"]: c for c in s["per_cohort"]}
    assert (per["A"]["n_markers_processed"], per["A"]["n_allele_mismatch"]) == (5, 0)
    assert (per["B"]["n_markers_processed"], per["B"]["n_allele_mismatch"]) == (4, 1)
    assert s["caveats"][-1].startswith("1 cohort rows were dropped by METAL because their allele strings")
    assert s["freq_source"] == "pass1" and s["metal_runs"]["freq"] is None


def _overlap_cohorts(n=30000, seed=7):
    """Three cohorts of n null markers, keyed by file_id. A and B share samples: their Z-scores correlate at 0.4.
    C is independent and lacks every third null marker. Three planted signals are in all three cohorts; B reports
    the other allele as its effect allele at the third."""
    rng = random.Random(seed)
    cases = {"fa": (2000, 8000), "fb": (1500, 6000), "fc": (500, 20000)}

    def row(fid, snp_id, effect, other, z, beta, eaf):
        chrom, pos = snp_id.split(":")[:2]
        p = "%.6g" % math.erfc(abs(z) / math.sqrt(2))
        return {"SNP_ID": snp_id, "Chromosome": chrom, "Position": pos, "Effect_allele": effect,
                "Non-effect_allele": other, "Beta": beta, "SE": 0.1, "P-value": p,
                "Effect_AF": eaf, "N_CAS": cases[fid][0], "N_CON": cases[fid][1]}

    data = {fid: [] for fid in cases}
    for i in range(n):
        snp_id = f"1:{1000 + i}:A:G"
        shared = rng.gauss(0, 1)
        z = {"fa": math.sqrt(0.4) * shared + math.sqrt(0.6) * rng.gauss(0, 1),
             "fb": math.sqrt(0.4) * shared + math.sqrt(0.6) * rng.gauss(0, 1),
             "fc": rng.gauss(0, 1)}
        for fid, zi in z.items():
            if fid == "fc" and i % 3 == 0:
                continue
            data[fid].append(row(fid, snp_id, "G", "A", zi, zi * 0.1, 0.3))
    for snp_id, zi in (("2:5000:A:G", 8), ("3:5000:A:G", -8), ("4:5000:A:G", 8)):
        for fid in cases:
            if fid == "fb" and snp_id == "4:5000:A:G":     # B reports the other allele as its effect allele
                data[fid].append(row(fid, snp_id, "A", "G", zi, -0.8, 0.7))
            else:
                data[fid].append(row(fid, snp_id, "G", "A", zi, zi * 0.1, 0.3))
    return data


def test_overlap_sensitivity_pass_against_real_metal(tmp_path):
    from sgc_metal.overlap import OVERLAP_TBL_COLUMNS
    from sgc_metal.run_metal import OVERLAP_NAMES, meta_analyze

    data = _overlap_cohorts()
    cohorts = [_meta_cohort("A", "fa", 2000, 8000), _meta_cohort("B", "fb", 1500, 6000),
               _meta_cohort("C", "fc", 500, 20000)]

    def run(name, **kw):
        return meta_analyze(cohorts, lambda co, p: write_munged(p, data[co["file_id"]]),
                            str(tmp_path / name / "w"), str(tmp_path / name / "o"), phenotype="T", ancestry="X",
                            sex="All", ignored=[], engine_version="METAL e2e", **kw)

    off, on = run("off"), run("on", overlap_sensitivity=True)
    off_dir, on_dir = tmp_path / "off" / "o", tmp_path / "on" / "o"

    # switch off: nothing new. switch on: the main outputs are the same.
    assert "overlap_sensitivity" not in off and not any((off_dir / n).exists() for n in OVERLAP_NAMES)
    assert gzip.open(off_dir / "metal.tbl.gz").read() == gzip.open(on_dir / "metal.tbl.gz").read()
    for name in ("top_loci.tsv", "metal.txt", "metal.tbl.info"):
        assert (off_dir / name).read_bytes() == (on_dir / name).read_bytes(), name
    drop = ("overlap_sensitivity", "metal_runs")
    assert {k: v for k, v in on.items() if k not in drop} == {k: v for k, v in off.items() if k not in drop}

    b = on["overlap_sensitivity"]
    assert "error" not in b and "skipped" not in b, b
    with gzip.open(on_dir / "metal_overlap.tbl.gz", "rt") as fh:
        assert fh.readline().rstrip("\n").split("\t") == OVERLAP_TBL_COLUMNS
        assert sum(1 for line in fh if line.strip()) == b["n_variants"] == 30003
    assert "## ERROR" not in (on_dir / "metal_overlap.log").read_text()
    assert "DEFAULTWEIGHT 1951.22\nPROCESS ../work/C_fc.tsv.gz" in (on_dir / "metal_overlap.txt").read_text()

    a, bb, c = b["per_cohort"]
    assert [x["weight"] for x in (a, bb, c)] == [6400.0, 4800.0, 1951.22]
    assert a["n_bins"] == 0 and a["rho_max_n_markers"] is None
    assert 0.3 < bb["rho_mean"] < 0.5, bb      # simulated 0.4
    assert bb["n_bins"] == 1 and bb["rho_max_n_markers"] == bb["n_null_markers"] > 0, bb   # one bin: all its markers
    assert c["rho_max"] < 0.1, c               # independent cohort
    # the estimate is applied: A and B's shared samples inflate the main lambda, and the pass deflates it
    assert b["lambda_gc"] < on["meta_lambda_gc"], (b["lambda_gc"], on["meta_lambda_gc"])   # seed 7: 0.980, 1.271

    with open(on_dir / "overlap_vs_main.tsv") as fh:
        leads = {(r["chromosome"], r["position"]): r for r in csv.DictReader(fh, delimiter="\t")}
    assert set(leads) == {("2", "5000"), ("3", "5000"), ("4", "5000")} and b["n_leads_compared"] == 3
    for r in leads.values():                    # both oriented to ALT, including the cohort-B allele swap
        assert float(r["main_zscore"]) * float(r["overlap_zscore"]) > 0, r
    assert float(leads[("3", "5000")]["overlap_zscore"]) < 0 < float(leads[("4", "5000")]["overlap_zscore"])
    # the direction is oriented with the Z: each cohort's sign for ALT, cohort B's at 4:5000 included
    assert {k: r["overlap_direction"] for k, r in leads.items()} == {
        ("2", "5000"): "+++", ("3", "5000"): "---", ("4", "5000"): "+++"}
