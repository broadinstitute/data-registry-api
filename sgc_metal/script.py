import math
import numbers
import os
import re

_HEAD = [
    "SCHEME STDERR",
    "AVERAGEFREQ ON",
    "MINMAXFREQ ON",
    "CUSTOMVARIABLE Ncases",
    "CUSTOMVARIABLE Ncontrols",
    "MARKER SNP_ID",
    "ALLELE Effect_allele Non-effect_allele",
    "EFFECT Beta",
    "STDERR SE",
    "PVALUE P-value",
    "FREQLABEL Effect_AF",
    "LABEL Ncases AS N_CAS",
    "LABEL Ncontrols AS N_CON",
]

# Opt-in sample-overlap sensitivity pass: SAMPLESIZE scheme with OVERLAP ON, one DEFAULTWEIGHT per cohort.
OVERLAP_ENV = "SGC_METAL_OVERLAP_SENSITIVITY"
WEIGHT_RULE = "effective N = 4 / (1/cases + 1/controls)"

_OVERLAP_HEAD = [
    "SCHEME SAMPLESIZE",
    "OVERLAP ON",
    "WEIGHTLABEL DONTUSECOLUMN",
    "CUSTOMVARIABLE Ncases",
    "CUSTOMVARIABLE Ncontrols",
    "MARKER SNP_ID",
    "ALLELE Effect_allele Non-effect_allele",
    "EFFECT Beta",
    "PVALUE P-value",
    "LABEL Ncases AS N_CAS",
    "LABEL Ncontrols AS N_CON",
]

# METAL splits script lines on whitespace, and OUTFILE's prefix is a path.
_UNSAFE = re.compile(r"[^A-Za-z0-9_.-]")


def sanitise(s) -> str:
    return _UNSAFE.sub("_", str(s or ""))


def outfile_prefix(phenotype: str, ancestry: str, sex: str) -> str:
    return f"{sanitise(phenotype)}_{sanitise(ancestry)}_{sanitise(sex)}_"


def render_script(process_paths: list[str], out_prefix: str, *, heterogeneity: bool = True) -> str:
    """METAL script over process_paths. heterogeneity=False (the frequency pass) runs a
    plain ANALYZE, which reads every input once instead of twice."""
    lines = list(_HEAD)
    lines += [f"PROCESS {p}" for p in process_paths]
    lines += [f"OUTFILE {out_prefix} .tbl", "ANALYZE HETEROGENEITY" if heterogeneity else "ANALYZE", "QUIT"]
    return "\n".join(lines) + "\n"


def _positive(x) -> bool:
    return isinstance(x, numbers.Real) and math.isfinite(x) and x > 0


def effective_n(cases, controls) -> float | None:
    """WEIGHT_RULE, unrounded; None unless both counts are finite numbers above 0."""
    if not (_positive(cases) and _positive(controls)):
        return None
    return 4 / (1 / cases + 1 / controls)


def cohort_weights(used: list[dict]) -> list[float]:
    """effective_n per cohort, rounded to 2 decimals, in order. ValueError names the first cohort without counts."""
    weights = []
    for co in used:
        n = effective_n(co.get("cases"), co.get("controls"))
        if n is None:
            raise ValueError(f"cohort {co.get('dataset')} has no positive case and control count")
        weights.append(round(n, 2))
    return weights


def render_overlap_script(process_paths: list[str], weights: list[float], out_prefix: str) -> str:
    """METAL script for the sample-overlap sensitivity pass: one DEFAULTWEIGHT per PROCESS, plain ANALYZE."""
    if len(process_paths) != len(weights):
        raise ValueError(f"{len(process_paths)} inputs but {len(weights)} weights")
    lines = list(_OVERLAP_HEAD)
    for path, weight in zip(process_paths, weights):
        lines += [f"DEFAULTWEIGHT {weight:.2f}", f"PROCESS {path}"]
    lines += [f"OUTFILE {out_prefix} .tbl", "ANALYZE", "QUIT"]
    return "\n".join(lines) + "\n"


def tbl_path(work_dir: str, out_prefix: str) -> str:
    return os.path.join(work_dir, out_prefix + "1.tbl")
