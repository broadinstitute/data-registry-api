"""Readers for the sample-overlap sensitivity pass (METAL SCHEME SAMPLESIZE + OVERLAP ON): the per-input
overlap estimates in its log, and its results table compared against the main run's top_loci.tsv."""
import csv
import re
from array import array

import numpy as np
import pandas as pd

from sgc_metal.summarize import LOG10_GWS
from sgc_metal.tbl import direction_stats, effect_is_alt, parse_pvalue
from sgc_qc_plots.computations import lambda_gc

OVERLAP_TBL_COLUMNS = ["MarkerName", "Allele1", "Allele2", "Weight", "Zscore", "N", "P-value", "Direction",
                       "Ncases", "Ncontrols"]
OVERLAP_VS_MAIN_COLUMNS = ["chromosome", "position", "ref", "alt", "main_beta", "main_se", "main_zscore",
                           "main_pvalue", "main_n_cohorts", "orientation", "overlap_zscore", "overlap_pvalue",
                           "overlap_n", "overlap_weight", "overlap_direction", "overlap_n_cohorts"]

_PROCESSING_RE = re.compile(r"^## Processing file '(.*)'$")
_OVERLAP_RE = re.compile(r"^## Samples overlap for (\d+) marker\(s\) with .*: (-?\d+(?:\.\d*)?(?:[eE][+-]?\d+)?)$")
_OVERLAP_LINE = "## Samples overlap"
_END_OF_INPUTS = "## Executing meta-analysis"
# The top_loci.tsv columns read here (a later extra column is fine).
_TOP_LOCI_READ = ("chromosome", "position", "ref", "alt", "beta", "se", "pvalue_str", "n_cohorts", "orientation")
_NA = "NA"
_SWAP_SIGNS = str.maketrans("+-", "-+")  # a Direction string for Allele1 -> the same for the other allele


def parse_overlap_log(log_path: str) -> dict[str, dict]:
    """{input path: {"n_bins", "n_null_markers", "rho_mean", "rho_max", "rho_max_n_markers"}} from METAL's
    overlap lines, each following the PROCESS line of the input it belongs to. rho_mean is weighted by
    marker count; rho_max_n_markers is the marker count of the bin whose estimate is rho_max (the largest
    count if several bins share it). An input without such lines (the first one) gets 0, 0, None, None,
    None. An overlap line in another format (e.g. a nan estimate) raises ValueError rather than being left
    out of the numbers."""
    sums: dict[str, list] = {}  # path -> [n_bins, n_markers, sum(n * rho), max rho, markers behind max rho]
    current = None
    with open(log_path, errors="replace") as fh:
        for line in fh:
            line = line.rstrip("\n")
            if line.startswith(_END_OF_INPUTS):
                break
            if m := _PROCESSING_RE.match(line):
                current = sums.setdefault(m.group(1), [0, 0, 0.0, None, None])
            elif line.startswith(_OVERLAP_LINE):
                if not (m := _OVERLAP_RE.match(line)):
                    raise ValueError(f"unparsable overlap line in {log_path}: {line!r}")
                if current is not None:
                    n, rho = int(m.group(1)), float(m.group(2))
                    current[0] += 1
                    current[1] += n
                    current[2] += n * rho
                    if current[3] is None or rho > current[3]:
                        current[3], current[4] = rho, n
                    elif rho == current[3]:
                        current[4] = max(current[4], n)
    return {path: {"n_bins": n_bins, "n_null_markers": n, "rho_mean": total / n if n else None, "rho_max": rho_max,
                   "rho_max_n_markers": n_at_max}
            for path, (n_bins, n, total, rho_max, n_at_max) in sums.items()}


def compare_with_main(overlap_tbl: str, top_loci_path: str, out_path: str) -> dict:
    """Stream the plain-text sensitivity table once: count variants, lambda and genome-wide hits over the rows
    seen in two or more cohorts (as the main summary does), and keep only the rows of the main run's top loci.
    Writes out_path with one OVERLAP_VS_MAIN_COLUMNS row per top_loci.tsv row, in its order. A malformed
    input raises ValueError (or OSError when unreadable)."""
    with open(top_loci_path, newline="") as fh:
        reader = csv.DictReader(fh, delimiter="\t")
        if not set(_TOP_LOCI_READ) <= set(reader.fieldnames or []):
            raise ValueError(f"unexpected top_loci.tsv header: {reader.fieldnames}")
        leads = list(reader)
    wanted = {_marker(r) for r in leads}

    found = {}
    n_variants = n_sig = 0
    pvalues = array("d")  # two-or-more-cohort rows only
    with open(overlap_tbl) as fh:
        header = fh.readline().rstrip("\r\n").split("\t")
        if header != OVERLAP_TBL_COLUMNS:
            raise ValueError(f"unexpected overlap .tbl header: {header}")
        for line in fh:
            line = line.rstrip("\r\n")
            if not line:
                continue
            f = line.split("\t")
            if len(f) < len(OVERLAP_TBL_COLUMNS):
                raise ValueError(f"short overlap .tbl row ({len(f)} of {len(OVERLAP_TBL_COLUMNS)} fields): {line!r}")
            n_variants += 1
            if direction_stats(f[7])[0] >= 2:
                pvalue, log10p = parse_pvalue(f[6])
                pvalues.append(pvalue)  # clamped to the smallest double: finite in lambda
                if log10p < LOG10_GWS:  # exact below double range
                    n_sig += 1
            if f[0] in wanted:
                found[f[0]] = f

    with open(out_path, "w", newline="") as fh:
        writer = csv.writer(fh, delimiter="\t", lineterminator="\n")
        writer.writerow(OVERLAP_VS_MAIN_COLUMNS)
        for lead in leads:
            writer.writerow(_comparison_row(lead, found.get(_marker(lead))))

    lam = float(lambda_gc(pd.Series(np.asarray(pvalues)))) if len(pvalues) else None
    n_compared = sum(1 for lead in leads if _marker(lead) in found)
    return {"n_variants": n_variants, "n_variants_2plus": len(pvalues), "lambda_gc": lam,
            "n_genome_wide_sig": n_sig, "n_leads_compared": n_compared, "n_leads_missing": len(leads) - n_compared}


def _marker(lead: dict) -> str:
    return f"{lead['chromosome']}:{lead['position']}:{lead['ref']}:{lead['alt']}"


def _comparison_row(lead: dict, tbl_row: list | None) -> list:
    """A top_loci row (strings passed through) beside the sensitivity row for the same marker, or NA.
    METAL's Zscore and Direction are for Allele1, the main run's beta for ALT: when Allele1 is REF both are
    flipped to ALT; when it matches neither (orientation unresolved) both stay for Allele1."""
    se = float(lead["se"])
    main = [lead["chromosome"], lead["position"], lead["ref"], lead["alt"], lead["beta"], lead["se"],
            float(lead["beta"]) / se if se else _NA, lead["pvalue_str"], lead["n_cohorts"], lead["orientation"]]
    if tbl_row is None:
        return main + [_NA] * 6
    _, allele1, allele2, weight, zscore, n, pvalue, direction = tbl_row[:8]
    z = float(zscore)
    flip = effect_is_alt(allele1, allele2, lead["ref"], lead["alt"]) is False
    if flip:
        z, direction = -z, direction.translate(_SWAP_SIGNS)  # only + and - swap: "0", "?" stay
    if z == 0:
        z = 0.0  # never -0.0, flipped or not, whatever METAL printed (-0.000 included)
    return main + [z, pvalue, n, weight, direction, direction_stats(direction)[0]]
