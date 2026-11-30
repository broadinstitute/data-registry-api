"""Summarises MR-MEGA's mrmega.result and fixP.r's mrmega.result.fixedP, and estimates the Fargate cost.

Stdlib only: the Batch worker image has no pandas or numpy. The result files can have tens of millions of rows,
so they are streamed line by line."""
import itertools
import json
import math
import os
import urllib.request

FARGATE_VCPU_HOUR_USD = 0.04048
FARGATE_GB_HOUR_USD = 0.004445

_P_NAMES = ("association", "ancestry_het", "residual_het")
_RAW_P = tuple(f"P-value_{name}" for name in _P_NAMES)      # MR-MEGA's spelling
_FIXED_P = tuple(f"P.value_{name}" for name in _P_NAMES)    # R's read.table renames the hyphen to a dot
_RAW_COLUMNS = ("MarkerName", "Ncohort", "Comments") + _RAW_P
_FIXED_COLUMNS = ("MarkerName",) + _FIXED_P
_REL_DIFF_MIN_RAW_P = 1e-12     # below this a 6-digit raw p is too coarse for its relative difference to mean much
_UNDERFLOW_MAX_RAW_P = 1e-14    # raw p this small is (or is next to) an underflow to 0


class SummaryError(RuntimeError):
    """The raw and fixP result files cannot be summarised: a column is missing, the rows do not line up, or a
    value is unreadable."""


def _read_header(f, path: str, needed: tuple[str, ...]) -> dict[str, int]:
    """Column name -> position, from the file's header line."""
    index = {name: i for i, name in enumerate(f.readline().rstrip("\r\n").split("\t"))}
    missing = [name for name in needed if name not in index]
    if missing:
        raise SummaryError(f"{path} is missing column(s): {', '.join(missing)}")
    return index


def _split(line: str, last_needed: int, path: str, row: int) -> list[str]:
    fields = line.rstrip("\r\n").split("\t")
    if len(fields) <= last_needed:
        raise SummaryError(f"{path} row {row} has {len(fields)} fields, too few for the columns this summary reads")
    return fields


def _p_value(text: str, path: str, column: str, row: int) -> float | None:
    """A p-value as a float; None for NA (R's and MR-MEGA's missing) and for anything not finite."""
    if text == "NA":
        return None
    try:
        value = float(text)
    except ValueError:
        raise SummaryError(f"{path} row {row}: unreadable {column} value {text!r}") from None
    return value if math.isfinite(value) else None


def summarize_results(raw_path: str, fixed_path: str, pc: int, sig: float = 5e-8) -> dict:
    """Stream mrmega.result and mrmega.result.fixedP in lockstep (same rows, same order) and return the marker
    counts, the Ncohort histogram, the Comments tally, the genome-wide significant count (fixed association
    p < sig) and how far fixP.r moved the three p columns. Rows are numbered from 1, after the header."""
    top_bucket = f">={pc + 3}"
    ncohort_hist = {str(n): 0 for n in range(1, pc + 3)}
    ncohort_hist[top_bucket] = 0
    comments: dict[str, int] = {}
    n_markers = n_analysed = n_genome_wide_sig = n_changed = n_underflow_recovered = 0
    max_rel_diff = 0.0
    with open(raw_path) as raw, open(fixed_path) as fixed:
        raw_idx = _read_header(raw, raw_path, _RAW_COLUMNS)
        fixed_idx = _read_header(fixed, fixed_path, _FIXED_COLUMNS)
        marker_col, ncohort_col, comments_col = (raw_idx[name] for name in _RAW_COLUMNS[:3])
        raw_p_cols = tuple(raw_idx[name] for name in _RAW_P)
        fixed_marker_col = fixed_idx["MarkerName"]
        fixed_p_cols = tuple(fixed_idx[name] for name in _FIXED_P)
        raw_last = max(raw_idx[name] for name in _RAW_COLUMNS)
        fixed_last = max(fixed_idx[name] for name in _FIXED_COLUMNS)
        for row, (raw_line, fixed_line) in enumerate(itertools.zip_longest(raw, fixed), start=1):
            if raw_line is None or fixed_line is None:
                shorter = raw_path if raw_line is None else fixed_path
                raise SummaryError(f"row count differs: {shorter} ends after row {row - 1}")
            raw_fields = _split(raw_line, raw_last, raw_path, row)
            fixed_fields = _split(fixed_line, fixed_last, fixed_path, row)
            if raw_fields[marker_col] != fixed_fields[fixed_marker_col]:
                raise SummaryError(f"row {row}: MarkerName {raw_fields[marker_col]!r} in {raw_path} "
                                   f"but {fixed_fields[fixed_marker_col]!r} in {fixed_path}")
            n_markers += 1

            try:
                ncohort = int(raw_fields[ncohort_col])
            except ValueError:
                raise SummaryError(f"row {row}: unreadable Ncohort value {raw_fields[ncohort_col]!r}") from None
            bucket = str(ncohort) if ncohort < pc + 3 else top_bucket
            if bucket not in ncohort_hist:
                raise SummaryError(f"row {row}: Ncohort {ncohort} is below 1")
            ncohort_hist[bucket] += 1

            if raw_fields[comments_col] == "NA":
                n_analysed += 1
            else:
                comments[raw_fields[comments_col]] = comments.get(raw_fields[comments_col], 0) + 1

            for p_name, raw_col, fixed_col in zip(_P_NAMES, raw_p_cols, fixed_p_cols):
                raw_p = _p_value(raw_fields[raw_col], raw_path, p_name, row)
                fixed_p = _p_value(fixed_fields[fixed_col], fixed_path, p_name, row)
                if p_name == "association" and fixed_p is not None and fixed_p < sig:
                    n_genome_wide_sig += 1
                if raw_p is None or fixed_p is None:
                    continue
                if raw_p != fixed_p:
                    n_changed += 1
                    if raw_p <= _UNDERFLOW_MAX_RAW_P:
                        n_underflow_recovered += 1
                if raw_p > _REL_DIFF_MIN_RAW_P:
                    max_rel_diff = max(max_rel_diff, abs(fixed_p - raw_p) / raw_p)
    return {"n_markers": n_markers,
            "ncohort_hist": ncohort_hist,
            "n_analysed": n_analysed,
            "comments": comments,
            "n_genome_wide_sig": n_genome_wide_sig,
            "fixp_check": {"n_values_changed": n_changed,
                           "max_rel_diff_raw_p_gt_1e-12": max_rel_diff,
                           "n_underflow_recovered": n_underflow_recovered}}


def estimate_cost_usd(vcpu: float, memory_gb: float, seconds: float) -> float:
    """Fargate on-demand cost of running vcpu/memory_gb for `seconds`, in USD to the cent."""
    return round(seconds / 3600 * (vcpu * FARGATE_VCPU_HOUR_USD + memory_gb * FARGATE_GB_HOUR_USD), 2)


def task_limits(metadata_uri: str | None = None, timeout: float = 2.0) -> dict | None:
    """This ECS task's CPU and memory limits from the v4 task metadata endpoint (the argument, else
    ECS_CONTAINER_METADATA_URI_V4), as {"vcpu", "memory_gb"}. None when there is no endpoint (not on ECS) or
    anything at all goes wrong: this only feeds a cost estimate and must never fail a run."""
    uri = metadata_uri or os.environ.get("ECS_CONTAINER_METADATA_URI_V4")
    if not uri:
        return None
    try:
        with urllib.request.urlopen(f"{uri}/task", timeout=timeout) as response:
            limits = json.load(response)["Limits"]
        return {"vcpu": limits["CPU"], "memory_gb": limits["Memory"] / 1024}   # Memory is in MiB
    except Exception:
        return None
