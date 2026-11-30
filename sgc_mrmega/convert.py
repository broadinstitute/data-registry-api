"""Convert a munged per-cohort GWAS (standardised.tsv.gz) to MR-MEGA's input format."""
import gzip
import math

MUNGED_COLUMNS = ("SNP_ID", "Chromosome", "Position", "Effect_allele", "Non-effect_allele",
                  "Beta", "SE", "Effect_AF", "Imp_Quality", "N_CAS", "N_CON")
COMMON_COLUMNS = ("MARKERNAME", "EA", "NEA", "EAF", "N", "CHROMOSOME", "POSITION", "INFO")
_MODE_COLUMNS = {"qt": ("BETA", "SE"), "or": ("OR", "OR_95L", "OR_95U")}
_Z95 = 1.96
_CHROMS = {**{str(c): str(c) for c in range(1, 23)}, "X": "23", "Y": "24"}
NA = "NA"


class ConvertError(RuntimeError):
    pass


def output_columns(input_mode: str) -> tuple[str, ...]:
    if input_mode not in _MODE_COLUMNS:
        raise ValueError(f"input_mode must be one of {sorted(_MODE_COLUMNS)}, got {input_mode!r}")
    return COMMON_COLUMNS + _MODE_COLUMNS[input_mode]


def _finite(text: str) -> float | None:
    """The float value of text, or None when it is not a finite number (NA, nan, inf, junk)."""
    try:
        value = float(text)
    except ValueError:
        return None
    return value if math.isfinite(value) else None


def _or_values(beta: float, se: float) -> list[str] | None:
    """OR and its 95% bounds as repr strings, or None when any of them overflows or underflows to 0."""
    try:
        values = [math.exp(beta), math.exp(beta - _Z95 * se), math.exp(beta + _Z95 * se)]
    except OverflowError:
        return None
    # exp underflows to 0.0 without raising, and MR-MEGA takes log(OR) (-inf for 0)
    if not all(math.isfinite(v) and v > 0 for v in values):
        return None
    return [repr(v) for v in values]


def convert_file(src_gz: str, dst_tsv: str, input_mode: str) -> dict:
    """Stream src_gz into a plain TSV at dst_tsv, dropping rows MR-MEGA cannot use.

    Returns {"rows_in", "rows_out", "dropped": {bad_eaf, bad_beta_se, bad_chrom, or_overflow}}.
    """
    columns = output_columns(input_mode)
    dropped = {"bad_eaf": 0, "bad_beta_se": 0, "bad_chrom": 0, "or_overflow": 0}
    rows_in = rows_out = 0
    with gzip.open(src_gz, "rt") as src:
        header = src.readline().rstrip("\n").split("\t")
        missing = [c for c in MUNGED_COLUMNS if c not in header]
        if missing:
            raise ConvertError(f"{src_gz}: missing required column(s) {', '.join(missing)}")
        ix = {c: header.index(c) for c in MUNGED_COLUMNS}
        with open(dst_tsv, "w") as dst:
            dst.write("\t".join(columns) + "\n")
            for line in src:
                line = line.rstrip("\n")
                if not line:
                    continue
                rows_in += 1
                f = line.split("\t")
                eaf = _finite(f[ix["Effect_AF"]])
                if eaf is None or not 0 <= eaf <= 1:
                    dropped["bad_eaf"] += 1
                    continue
                beta, se = _finite(f[ix["Beta"]]), _finite(f[ix["SE"]])
                if beta is None or se is None or se <= 0:
                    dropped["bad_beta_se"] += 1
                    continue
                chrom = _CHROMS.get(f[ix["Chromosome"]])
                if chrom is None:
                    dropped["bad_chrom"] += 1
                    continue
                if input_mode == "or":
                    effect = _or_values(beta, se)
                    if effect is None:
                        dropped["or_overflow"] += 1
                        continue
                else:
                    effect = [f[ix["Beta"]], f[ix["SE"]]]
                n_parts = [_finite(f[ix["N_CAS"]]), _finite(f[ix["N_CON"]])]
                info = _finite(f[ix["Imp_Quality"]])
                dst.write("\t".join([
                    f[ix["SNP_ID"]], f[ix["Effect_allele"]], f[ix["Non-effect_allele"]], f[ix["Effect_AF"]],
                    str(int(sum(n for n in n_parts if n is not None))), chrom, f[ix["Position"]],
                    f[ix["Imp_Quality"]] if info is not None else NA, *effect]) + "\n")
                rows_out += 1
    return {"rows_in": rows_in, "rows_out": rows_out, "dropped": dropped}
