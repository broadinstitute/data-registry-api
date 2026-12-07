"""SGC forest-plot lookups (no DB, S3 or FastAPI in the logic: all IO goes through an injected ForestIO).

A forest plot shows one variant across a meta-analysis (the pooled METAL record) and the cohorts
that fed it. These functions turn the pooled record and each cohort's munged record into rows that
all report beta and frequency for the marker's ALT allele, work out weights and warnings, and
serialise a result to TSV. `lookup` ties them together: it validates the requested METAL runs,
reads the variant from each run's indexed metal.pos.tsv.gz and from each contributing cohort's
indexed standardised.tsv.gz, and builds one group per run. `s3_forest_io` builds the real ForestIO
(the DB and S3) that the API route passes to `lookup`.

Input records are dicts keyed by column name: `sgc_metal.pos_index.POS_COLUMNS` for the pooled
record (a row of metal.pos.tsv.gz) and `sgc_munge.columns.OUTPUT_COLUMNS` for a cohort record (a
row of standardised.tsv.gz). Every number in a row is finite or None, so rows serialise to JSON.
"""
import json
import logging
import math
import os
import re
import shutil
import tempfile
import time
from concurrent.futures import ALL_COMPLETED, FIRST_EXCEPTION, ThreadPoolExecutor, wait
from dataclasses import dataclass
from typing import Callable, Optional

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

from dataregistry.api import s3, sgc_ma_results, sgc_munge_results
from sgc_ma import indexed
from sgc_ma.indexed import CANONICAL_CONTIGS
from sgc_metal.pos_index import FOREST_INDEX_NAME, POS_COLUMNS
from sgc_metal.tbl import direction_stats, effect_is_alt, parse_marker, parse_pvalue
from sgc_munge.columns import OUTPUT_COLUMNS

logger = logging.getLogger(__name__)

MAX_RUNS = 20
MAX_COHORT_FILES = 150
REQUEST_BUDGET_S = 30.0
MAX_WORKERS = 16
INDEL_WINDOW_BP = 1600
SNV_PADDING_BP = 10                                  # how far left of an SNV's position a padded report may sit
PRESIGN_TTL_S = 300                                  # life of the presigned URL a read goes through
_MISSING_KEY_CODES = frozenset({"404", "NoSuchKey", "NotFound"})
# Bounds for the forest S3 client, so a stuck S3 call fails in tens of seconds rather than minutes.
_S3_CONFIG = Config(connect_timeout=5, read_timeout=15, retries={"max_attempts": 2})
_QUERY_STRING_RE = re.compile(r"\?[^\s`'\"]*")

_Z95 = 1.96
_CHROM_ALIASES = {"23": "X", "24": "Y"}
_ALLELES_RE = re.compile(r"[ACGTN]+")
_DIGITS_RE = re.compile(r"[0-9]+")
_VARIANT_FORMS = ("expected chrom:pos or chrom:pos:ref:alt, for example 6:31274954 or 6:31274954:T:A "
                  "(chrom 1-22, X or Y; ref and alt made of A, C, G, T, N)")

_W_NOT_IN_META = "Found in this cohort's file, but this cohort is not part of the meta-analysis for this variant."
_W_ABSENT = "Counted in the meta-analysis, but this variant was not found in the cohort's file."
_W_SIGN = ("The sign of this cohort's effect disagrees with its direction in the meta-analysis "
           "(after aligning both to the ALT allele).")
_W_MUNGE_CHANGED = ("The cohort's munged file changed after this meta-analysis ran, so its values may "
                    "differ from what was pooled.")

TSV_COLUMNS = [
    "row_type", "run_id", "phenotype", "ancestry", "sex", "run_label", "marker", "effect_allele",
    "other_allele", "file_id", "cohort", "dataset", "cohort_ancestry", "cohort_sex", "cases", "controls",
    "status", "orientation", "beta", "se", "ci_low", "ci_high", "or", "or_ci_low", "or_ci_high",
    "pvalue_str", "log10p", "freq", "info", "in_meta", "weight_pct", "i2", "het_chisq", "het_df", "het_p",
    "direction", "n_cohorts", "rsid", "munge_changed_since_run", "warnings"]
# Row keys copied to a TSV line under the same name; the rest (cases/controls/freq/...) are mapped
# in to_tsv. Anything a row lacks comes out as NA.
_POOLED_TSV_KEYS = ("orientation", "beta", "se", "ci_low", "ci_high", "or", "or_ci_low", "or_ci_high",
                    "pvalue_str", "log10p", "i2", "het_chisq", "het_df", "het_p", "direction", "n_cohorts")
_COHORT_TSV_KEYS = ("file_id", "cohort", "dataset", "cases", "controls", "status", "orientation", "beta", "se",
                    "ci_low", "ci_high", "or", "or_ci_low", "or_ci_high", "pvalue_str", "log10p", "info",
                    "in_meta", "weight_pct", "rsid", "munge_changed_since_run")
_TSV_UNSAFE = str.maketrans({"\t": " ", "\n": " ", "\r": " "})


class ForestError(Exception):
    """A request problem with the HTTP status to answer it with."""

    def __init__(self, status_code: int, detail: str):
        super().__init__(detail)
        self.status_code = status_code
        self.detail = detail


@dataclass(frozen=True)
class Variant:
    chrom: str
    pos: int
    ref: Optional[str]
    alt: Optional[str]


def _bad_variant(text: str) -> ForestError:
    return ForestError(422, f"cannot read variant {text[:100]!r}: {_VARIANT_FORMS}")


def parse_variant(text: str) -> Variant:
    """Parse `chrom:pos` or `chrom:pos:ref:alt`. A `chr` prefix is dropped, 23/24 become X/Y and
    alleles are upper-cased. Anything else raises ForestError(422)."""
    parts = text.strip().split(":")
    if len(parts) not in (2, 4):
        raise _bad_variant(text)
    chrom = parts[0]
    if chrom[:3].lower() == "chr":
        chrom = chrom[3:]
    chrom = chrom.upper()
    chrom = _CHROM_ALIASES.get(chrom, chrom)
    if chrom not in CANONICAL_CONTIGS or not _DIGITS_RE.fullmatch(parts[1]) or int(parts[1]) < 1:
        raise _bad_variant(text)
    pos = int(parts[1])
    if len(parts) == 2:
        return Variant(chrom, pos, None, None)
    ref, alt = parts[2].upper(), parts[3].upper()
    if not (_ALLELES_RE.fullmatch(ref) and _ALLELES_RE.fullmatch(alt)):
        raise _bad_variant(text)
    return Variant(chrom, pos, ref, alt)


def resolve_marker(v: Variant, markers: list[str]) -> str | list[str]:
    """The METAL marker for a variant, out of the markers found at its position. With alleles: the
    marker with ref/alt in either order, else 404. Without: the single marker, or all of them
    sorted when there are several (the caller asks which one is meant), or 404 when there are none."""
    found = set(markers)
    if v.ref is not None:
        for marker in (f"{v.chrom}:{v.pos}:{v.ref}:{v.alt}", f"{v.chrom}:{v.pos}:{v.alt}:{v.ref}"):
            if marker in found:
                return marker
        raise ForestError(404, f"no meta-analysis has variant {v.chrom}:{v.pos}:{v.ref}:{v.alt}")
    if not found:
        raise ForestError(404, f"no meta-analysis has a variant at {v.chrom}:{v.pos}")
    return found.pop() if len(found) == 1 else sorted(found)


def cohort_window(marker: str) -> tuple[int, int]:
    """The (start, end) region to read from a cohort's file for a marker. A single-base SNV gets a
    short window ending at its position, since a cohort that reported it with shared padding
    (TA/TG at 100) is munged to 101:A:G but keeps the reported position 100. Anything else gets a
    wider window, as the cohort may have reported the indel at a shifted position or in another form."""
    _, pos, ref, alt = parse_marker(marker)
    if len(ref) == 1 and len(alt) == 1:
        return max(1, pos - SNV_PADDING_BP), pos
    longest = max(len(ref), len(alt))
    return max(1, pos - longest), pos + INDEL_WINDOW_BP + longest


def direction_index(per_cohort: list[dict]) -> dict[str, int]:
    """file_id -> position of the cohort's character in METAL's Direction string. METAL only saw the
    entries that were used, so skipped and ignored ones do not count."""
    index = {}
    n = 0
    for entry in per_cohort:
        if entry.get("skipped"):
            continue
        index[entry["file_id"]] = n
        n += 1
    return index


# ---- values --------------------------------------------------------------------------------------

def _missing(s: Optional[str]) -> bool:
    return s is None or s.strip() == "" or s.strip().upper() in ("NA", "NAN")


def _fin(x: Optional[float]) -> Optional[float]:
    return x if x is not None and math.isfinite(x) else None


def _num(s: Optional[str]) -> Optional[float]:
    """A finite float, or None for NA/empty/nan/inf. Text that is not a number raises ValueError."""
    return None if _missing(s) else _fin(float(s))


def _count(s: Optional[str]) -> Optional[float]:
    v = _num(s)
    return int(v) if v is not None and v.is_integer() else v


def _text(s: Optional[str]) -> Optional[str]:
    return None if _missing(s) else s.strip()


def _exp(x: Optional[float]) -> Optional[float]:
    if x is None:
        return None
    try:
        return _fin(math.exp(x))
    except OverflowError:
        return None


def _log10p(pvalue_str: Optional[str]) -> Optional[float]:
    """log10 of METAL's p-value string. Exact below double range, where float() gives 0."""
    if pvalue_str is None:
        return None
    try:
        return _fin(parse_pvalue(pvalue_str)[1])
    except ValueError:
        return None


def _orientation(is_alt: Optional[bool]) -> str:
    return "unresolved" if is_alt is None else "as_reported" if is_alt else "flipped"


def _to_alt(beta: Optional[float], freq: Optional[float], is_alt: Optional[bool]) -> tuple:
    """(beta, freq) as reported, flipped to the ALT allele when the effect allele is REF."""
    if is_alt is False:
        beta = None if beta is None else 0.0 - beta      # 0.0 - x, so a zero beta does not become -0.0
        freq = None if freq is None else float(f"{1.0 - freq:.15g}")     # 1 - 0.8 is 0.19999999999999996
    return beta, freq


def _effect_fields(beta: Optional[float], se: Optional[float]) -> dict:
    ci_low = ci_high = None
    if beta is not None and se is not None:
        ci_low, ci_high = _fin(beta - _Z95 * se), _fin(beta + _Z95 * se)
    return {"beta": beta, "se": se, "ci_low": ci_low, "ci_high": ci_high, "or": _exp(beta),
            "or_ci_low": _exp(ci_low), "or_ci_high": _exp(ci_high)}


def pooled_row(rec: dict[str, str], marker: str) -> dict:
    """The meta-analysis row for a marker from its metal.pos.tsv.gz record (keyed by POS_COLUMNS).
    beta and freq are for the marker's ALT; `orientation` says what was done to get there."""
    _, _, ref, alt = parse_marker(marker)
    allele1, allele2 = rec["Allele1"].strip().upper(), rec["Allele2"].strip().upper()
    is_alt = effect_is_alt(allele1, allele2, ref, alt)
    beta, freq = _to_alt(_num(rec["Effect"]), _num(rec["Freq1"]), is_alt)
    pvalue_str = _text(rec["P-value"])
    direction = rec["Direction"].strip()
    het_df = _num(rec["HetDf"])
    return {
        "marker": marker, "allele1": allele1, "allele2": allele2, "orientation": _orientation(is_alt),
        **_effect_fields(beta, _num(rec["StdErr"])),
        "pvalue_str": pvalue_str, "log10p": _log10p(pvalue_str), "freq": freq,
        "i2": _num(rec["HetISq"]), "het_chisq": _num(rec["HetChiSq"]),
        "het_df": None if het_df is None else int(het_df), "het_p": _num(rec["HetPVal"]),
        "ncases": _count(rec["Ncases"]), "ncontrols": _count(rec["Ncontrols"]),
        "direction": direction, "n_cohorts": direction_stats(direction)[0],
    }


def _cohort_values(rec: dict[str, str], marker: str) -> dict:
    _, _, ref, alt = parse_marker(marker)
    effect, other = rec["Effect_allele"], rec["Non-effect_allele"]
    is_alt = effect_is_alt(effect, other, ref, alt)
    beta, eaf = _to_alt(_num(rec["Beta"]), _num(rec["Effect_AF"]), is_alt)
    pvalue_str = _text(rec["P-value"])
    return {
        "orientation": _orientation(is_alt), "effect_allele_reported": effect, "other_allele_reported": other,
        **_effect_fields(beta, _num(rec["SE"])),
        "pvalue_str": pvalue_str, "log10p": _log10p(pvalue_str), "eaf": eaf, "info": _num(rec["Imp_Quality"]),
        "n_cas": _count(rec["N_CAS"]), "n_con": _count(rec["N_CON"]), "rsid": _text(rec["RSID"]),
    }


def cohort_row(meta: dict, rec: Optional[dict[str, str]], *, marker: str, status: str,
               direction_char: Optional[str], a1_is_alt: Optional[bool], munge_changed: bool,
               error: Optional[str] = None) -> dict:
    """One cohort's row. `meta` is the run's per_cohort entry and `rec` the cohort's munged record
    (keyed by OUTPUT_COLUMNS), used only when status is "found"; any other status ("absent",
    "unavailable", "error") has no values. `direction_char` is the cohort's character in METAL's
    Direction string (None when the cohort is not in it), and `a1_is_alt` whether METAL's Allele1 is
    the marker's ALT. The row's warnings (plus `error`, if given) are filled in here."""
    if status == "found" and rec is None:
        raise ValueError("a found cohort row needs its record")
    row = {
        "file_id": meta["file_id"], "cohort": meta.get("cohort"), "dataset": meta.get("dataset"),
        "ancestry": meta.get("ancestry"), "sex": meta.get("sex"), "cases": meta.get("cases"),
        "controls": meta.get("controls"), "status": status, "orientation": None,
        "effect_allele_reported": None, "other_allele_reported": None, **_effect_fields(None, None),
        "pvalue_str": None, "log10p": None, "eaf": None, "info": None, "n_cas": None, "n_con": None,
        "rsid": None, "in_meta": direction_char not in (None, "?"), "weight_pct": None,
        "munge_changed_since_run": munge_changed, "warnings": [error] if error else [],
    }
    if status == "found":
        row.update(_cohort_values(rec, marker))
    row_warnings(row, direction_char=direction_char, a1_is_alt=a1_is_alt)
    return row


def _precision(se: Optional[float]) -> Optional[float]:
    """1/se^2, or None when se is missing, not positive, or so extreme that it overflows or vanishes."""
    if se is None or not se > 0:
        return None
    variance = se * se
    precision = 1.0 / variance if variance > 0 else None
    return precision if precision is not None and math.isfinite(precision) and precision > 0 else None


def add_weights(rows: list[dict]) -> None:
    """Set `weight_pct` on cohort rows: inverse-variance share, in percent, among the rows that are
    found, in the meta-analysis and have a positive se. Every other row gets None."""
    precision = [_precision(r["se"]) if r["status"] == "found" and r["in_meta"] else None for r in rows]
    total = sum(p for p in precision if p is not None)
    for row, p in zip(rows, precision):
        row["weight_pct"] = None if p is None else 100.0 * (p / total)     # p / total first: 100 * p can overflow


def row_warnings(row: dict, *, direction_char: Optional[str], a1_is_alt: Optional[bool]) -> list[str]:
    """Add this cohort row's warnings to row["warnings"] (each at most once) and return that list:
    found but not in the meta-analysis; in the meta-analysis but absent from the file; a sign
    disagreement with METAL's Direction; the munged file changed since the run."""
    warnings = row["warnings"]
    found = row["status"] == "found"
    checks = [
        (found and not row["in_meta"], _W_NOT_IN_META),
        (row["status"] == "absent" and row["in_meta"], _W_ABSENT),
        (found and _sign_disagrees(row, direction_char, a1_is_alt), _W_SIGN),
        (row["munge_changed_since_run"], _W_MUNGE_CHANGED),
    ]
    for applies, message in checks:
        if applies and message not in warnings:
            warnings.append(message)
    return warnings


def _sign_disagrees(row: dict, direction_char: Optional[str], a1_is_alt: Optional[bool]) -> bool:
    """METAL's Direction character is the cohort's sign for Allele1, so the ALT sign is that
    character when Allele1 is ALT and its opposite when Allele1 is REF. Compared with the row's
    ALT-oriented beta; not checked when either orientation is unresolved or the sign is unknown."""
    beta = row["beta"]
    if (row["orientation"] in (None, "unresolved") or a1_is_alt is None or direction_char not in ("+", "-")
            or beta is None or beta == 0):
        return False
    expect_positive = (direction_char == "+") == a1_is_alt
    return (beta > 0) != expect_positive


# ---- TSV -----------------------------------------------------------------------------------------

def _cell(v) -> str:
    if v is None or v == "":
        return "NA"
    if isinstance(v, bool):
        return "TRUE" if v else "FALSE"
    return str(v).translate(_TSV_UNSAFE)


def _tsv_line(values: dict) -> str:
    return "\t".join(_cell(values.get(col)) for col in TSV_COLUMNS)


def to_tsv(result: dict) -> str:
    """The lookup result as TSV: a header, then per run its pooled line followed by its cohort
    lines. Every line carries the marker's ALT as effect_allele and REF as other_allele."""
    marker = result["variant"]["marker"]
    _, _, ref, alt = parse_marker(marker)
    lines = ["\t".join(TSV_COLUMNS)]
    for group in result["groups"]:
        run = group["run"]
        base = {"run_id": run["id"], "phenotype": run["phenotype"], "ancestry": run["ancestry"],
                "sex": run["sex"], "run_label": run["label"], "marker": marker, "effect_allele": alt,
                "other_allele": ref}
        pooled = group["pooled"]
        if pooled is not None:
            lines.append(_tsv_line({
                **base, "row_type": "pooled", **{k: pooled[k] for k in _POOLED_TSV_KEYS},
                "cases": pooled["ncases"], "controls": pooled["ncontrols"], "freq": pooled["freq"]}))
        for row in group["cohorts"]:
            lines.append(_tsv_line({
                **base, "row_type": "cohort", **{k: row[k] for k in _COHORT_TSV_KEYS}, "freq": row["eaf"],
                "cohort_ancestry": row["ancestry"], "cohort_sex": row["sex"],
                "warnings": "; ".join(row["warnings"])}))
    return "\n".join(lines) + "\n"


def tsv_filename(result: dict) -> str:
    """forest_<phenotype or multi>_<chrom>_<pos>_<ref>_<alt>.tsv"""
    phenotypes = {g["run"]["phenotype"] for g in result["groups"]}
    phenotype = next(iter(phenotypes)) if len(phenotypes) == 1 else None
    chrom, pos, ref, alt = parse_marker(result["variant"]["marker"])
    safe = re.sub(r"[^A-Za-z0-9._-]", "_", str(phenotype)) if phenotype else "multi"
    return f"forest_{safe}_{chrom}_{pos}_{ref}_{alt}.tsv"


# ---- lookup --------------------------------------------------------------------------------------

@dataclass
class ForestIO:
    """Everything `lookup` reads, as callables. `fetch` runs on up to MAX_WORKERS threads at once.

    get_run          run id -> MA run dict (sgc_ma_results.get_sgc_ma_run), or None when unknown
    get_munge_rows   file ids -> {file_id: munge row with status, standardised_s3_key, updated_at}
    read_json        S3 key -> parsed JSON
    fetch            (data key, chrom, start, end) -> rows (lists of fields) of the indexed file at
                     that key in the 1-based inclusive range, or None when "<key>.tbi" does not exist
    """
    get_run: Callable[[str], Optional[dict]]
    get_munge_rows: Callable[[list[str]], dict[str, dict]]
    read_json: Callable[[str], dict]
    fetch: Callable[[str, str, int, int], Optional[list[list[str]]]]


@dataclass
class _Run:
    rid: str
    run: dict
    per_cohort: list[dict]
    pos_key: str


def _message(e: Exception) -> str:
    return str(e) or type(e).__name__


def _iso(value):
    return value.isoformat() if hasattr(value, "isoformat") else value


def _validate_runs(run_ids: list[str], io: ForestIO) -> list[_Run]:
    """Each run, in request order, must exist, have SUCCEEDED, be a METAL run and carry the
    position index; the first that does not raises ForestError. Reads each run's summary.json."""
    runs = []
    for rid in run_ids:
        run = io.get_run(rid)
        if run is None:
            raise ForestError(404, f"{rid}: unknown run")
        if run.get("status") != "SUCCEEDED":
            raise ForestError(422, f"{rid}: not SUCCEEDED")
        meta_key = run.get("meta_s3_key") or ""
        if not meta_key.endswith("metal.tbl.gz"):
            raise ForestError(422, f"{rid}: predates METAL")
        summary_key = run.get("summary_json_s3_key")
        summary = io.read_json(summary_key) if summary_key else {}
        if summary.get("forest_index") != FOREST_INDEX_NAME:        # the one name that is trusted
            raise ForestError(422, f"{rid}: not indexed")
        prefix, slash, _ = meta_key.rpartition("/")
        runs.append(_Run(rid, run, summary.get("per_cohort") or [], prefix + slash + FOREST_INDEX_NAME))
    return runs


def _wait(futures: list, deadline: float, return_when: str = ALL_COMPLETED) -> set:
    """The futures that are done at `deadline` (a time.monotonic() value), or sooner when
    `return_when` is FIRST_EXCEPTION and one raises."""
    done, _ = wait(futures, timeout=max(0.0, deadline - time.monotonic()), return_when=return_when)
    return done


def _read_pooled(io: ForestIO, pos_key: str, variant: Variant) -> Optional[list[dict]]:
    rows = io.fetch(pos_key, variant.chrom, variant.pos, variant.pos)
    return None if rows is None else [dict(zip(POS_COLUMNS, row)) for row in rows]


def _pooled_records(executor: ThreadPoolExecutor, io: ForestIO, runs: list[_Run], variant: Variant,
                    deadline: float) -> list[list[dict]]:
    """Per run, the records of its position index at the variant's position. A read that fails or
    misses the deadline fails the request: every group's identity depends on it. The first read to
    fail ends the wait at once, rather than after the slowest one."""
    def unreadable(r: _Run) -> ForestError:
        return ForestError(503, f"could not read meta-analysis results for run {r.rid}; try again")

    futures = [executor.submit(_read_pooled, io, r.pos_key, variant) for r in runs]
    done = _wait(futures, deadline, FIRST_EXCEPTION)
    for r, future in zip(runs, futures):         # name a run whose read failed, not one that is just still reading
        if future in done and future.exception() is not None:
            raise unreadable(r) from future.exception()
    out = []
    for r, future in zip(runs, futures):
        if future not in done:
            raise unreadable(r)
        records = future.result()
        if records is None:                      # no .tbi beside the data
            raise ForestError(422, f"{r.rid}: not indexed")
        out.append(records)
    return out


def _read_cohort(io: ForestIO, key: str, marker: str, chrom: str, window: tuple[int, int]) -> tuple:
    """(status, record, None) for one cohort file: "unavailable" without an index, "absent" when no
    row in the window has SNP_ID == marker, else "found" with the record."""
    rows = io.fetch(key, chrom, window[0], window[1])
    if rows is None:
        return "unavailable", None, None
    for row in rows:
        rec = dict(zip(OUTPUT_COLUMNS, row))
        if rec.get("SNP_ID") == marker:
            return "found", rec, None
    return "absent", None, None


def _cohort_outcomes(executor: ThreadPoolExecutor, io: ForestIO, file_ids: list[str], munge_rows: dict[str, dict],
                     marker: str, deadline: float, budget_s: float) -> dict[str, tuple]:
    """file_id -> (status, record, error): each distinct file is read once, in parallel, and what is
    not read by `deadline` is an error."""
    chrom, _, _, _ = parse_marker(marker)
    window = cohort_window(marker)
    outcomes, futures = {}, {}
    for file_id in file_ids:
        munged = munge_rows.get(file_id)
        key = munged.get("standardised_s3_key") if munged else None
        if munged is None or munged.get("status") != "SUCCEEDED" or not key:
            outcomes[file_id] = ("unavailable", None, None)
        else:
            futures[file_id] = executor.submit(_read_cohort, io, key, marker, chrom, window)
    done = _wait(list(futures.values()), deadline)
    for file_id, future in futures.items():
        if future not in done:
            outcomes[file_id] = ("error", None, f"timed out after {budget_s:g} s")
            continue
        try:
            outcomes[file_id] = future.result()
        except Exception as e:
            outcomes[file_id] = ("error", None, _message(e))
    return outcomes


def _used_entries(per_cohort: list[dict], file_ids: Optional[list[str]]) -> list[dict]:
    """The run's per_cohort entries that get a row: not skipped or ignored, and in `file_ids` when
    that is given (exact match)."""
    wanted = None if file_ids is None else set(file_ids)
    return [e for e in per_cohort if not e.get("skipped") and (wanted is None or e["file_id"] in wanted)]


def _munge_changed(munge_row: Optional[dict], run: dict) -> bool:
    """Whether the cohort's munged file was updated after the run was created (both datetimes)."""
    updated = munge_row.get("updated_at") if munge_row else None
    created = run.get("created_at")
    return updated is not None and created is not None and bool(updated > created)


def _a1_is_alt(pooled: Optional[dict]) -> Optional[bool]:
    return {"as_reported": True, "flipped": False}.get(pooled["orientation"]) if pooled else None


def _direction_char(pooled: Optional[dict], index: Optional[int]) -> Optional[str]:
    if pooled is None or index is None or index >= len(pooled["direction"]):
        return None
    return pooled["direction"][index]


def _cohort_rows(entries: list[dict], *, run: dict, pooled: Optional[dict], per_cohort: list[dict], marker: str,
                 outcomes: dict[str, tuple], munge_rows: dict[str, dict]) -> list[dict]:
    index = direction_index(per_cohort)
    a1_is_alt = _a1_is_alt(pooled)
    rows = []
    for entry in entries:
        file_id = entry["file_id"]
        status, rec, error = outcomes[file_id]
        common = {"marker": marker, "direction_char": _direction_char(pooled, index.get(file_id)),
                  "a1_is_alt": a1_is_alt, "munge_changed": _munge_changed(munge_rows.get(file_id), run)}
        try:
            rows.append(cohort_row(entry, rec, status=status, error=error, **common))
        except Exception as e:                   # e.g. a truncated line: this cohort is an error, not the request
            rows.append(cohort_row(entry, None, status="error", error=_message(e), **common))
    add_weights(rows)
    return rows


def lookup(*, variant_text: str, run_ids: list[str], file_ids: Optional[list[str]], cohorts: bool,
           io: ForestIO, budget_s: float = REQUEST_BUDGET_S) -> dict:
    """One variant across METAL runs and the cohort files behind them.

    `variant_text` is `chrom:pos` or `chrom:pos:ref:alt`; `run_ids` are MA run ids (duplicates
    dropped); `file_ids`, when not None, limits the cohort rows to those files (hex ids); with
    `cohorts` false no cohort file is read and every group's cohorts are []. All reads share one
    `budget_s` budget, measured from the start of the call.

    Returns {"variant", "groups", "warnings"}, with one group per run in request order:
    {"run": {...}, "pooled": pooled row or None, "cohorts": [cohort rows in per_cohort order]}. When
    `variant_text` has no alleles and several markers sit at the position, "groups" is [] and
    "markers" lists them (the caller asks which one is meant). Raises ForestError for a bad request
    (422), an unknown run or variant (404), meta-analysis results that cannot be read (503) or parsed (500)."""
    deadline = time.monotonic() + budget_s
    variant = parse_variant(variant_text)
    ids = list(dict.fromkeys(run_ids))
    if not ids or len(ids) > MAX_RUNS:
        raise ForestError(422, f"give between 1 and {MAX_RUNS} runs (got {len(ids)})")
    runs = _validate_runs(ids, io)

    executor = ThreadPoolExecutor(max_workers=MAX_WORKERS)
    try:
        records = _pooled_records(executor, io, runs, variant, deadline)
        at_position = [[rec for rec in recs if rec.get("Position") == str(variant.pos) and rec.get("MarkerName")]
                       for recs in records]
        marker = resolve_marker(variant, [rec["MarkerName"] for recs in at_position for rec in recs])
        if isinstance(marker, list):
            return {"variant": {"chrom": variant.chrom, "pos": variant.pos, "ref": None, "alt": None,
                                "marker": None, "effect_allele": None},
                    "markers": marker, "groups": [], "warnings": []}
        _, _, ref, alt = parse_marker(marker)

        warnings, pooled_rows = [], []
        for r, recs in zip(runs, at_position):
            rec = next((rec for rec in recs if rec["MarkerName"] == marker), None)
            try:
                pooled_rows.append(None if rec is None else pooled_row(rec, marker))
            except Exception as e:                # read, but not parseable: a data defect, so not worth a retry
                raise ForestError(500, f"meta-analysis result for run {r.rid} could not be parsed") from e
            if rec is None:
                run = r.run
                warnings.append(f"Run {r.rid} ({run.get('phenotype')}, {run.get('ancestry')}, {run.get('sex')}) "
                                f"has no result for {marker}.")

        entries = [_used_entries(r.per_cohort, file_ids) if cohorts else [] for r in runs]
        distinct = list(dict.fromkeys(e["file_id"] for run_entries in entries for e in run_entries))
        if len(distinct) > MAX_COHORT_FILES:
            raise ForestError(422, f"{len(distinct)} cohort files requested; at most {MAX_COHORT_FILES} per request")
        munge_rows = io.get_munge_rows(distinct) if distinct else {}
        outcomes = _cohort_outcomes(executor, io, distinct, munge_rows, marker, deadline, budget_s)

        groups = []
        for r, pooled, run_entries in zip(runs, pooled_rows, entries):
            run = r.run
            groups.append({
                "run": {"id": run["id"], "phenotype": run.get("phenotype"), "ancestry": run.get("ancestry"),
                        "sex": run.get("sex"), "label": run.get("label"), "created_at": _iso(run.get("created_at"))},
                "pooled": pooled,
                "cohorts": _cohort_rows(run_entries, run=run, pooled=pooled, per_cohort=r.per_cohort, marker=marker,
                                        outcomes=outcomes, munge_rows=munge_rows)})
        return {"variant": {"chrom": variant.chrom, "pos": variant.pos, "ref": ref, "alt": alt, "marker": marker,
                            "effect_allele": alt},
                "groups": groups, "warnings": warnings}
    finally:
        # Do not wait for reads still running: a hung one must not hold the response.
        executor.shutdown(wait=False, cancel_futures=True)


# ---- the real IO ---------------------------------------------------------------------------------

def s3_forest_io(engine, bucket: str) -> ForestIO:
    """A ForestIO over the database (`engine`) and the S3 bucket holding the runs' and cohorts' files.

    One boto3 client is shared by the callables (clients are thread-safe, and `fetch` runs on a
    pool), so build the ForestIO on one thread, not inside each worker. `fetch` downloads "<key>.tbi"
    into a private temp dir and reads the data through a presigned URL, so the index is always a
    LOCAL path (pysam would cache a remote index in the process cwd by basename, and every index here
    has the same basename). A failed read raises RuntimeError("could not read <key>") and nothing
    else, as pysam's own message carries the presigned URL."""
    client = boto3.client("s3", region_name=s3.S3_REGION, config=_S3_CONFIG)

    def read_json(key: str) -> dict:
        return json.loads(client.get_object(Bucket=bucket, Key=key)["Body"].read())

    def fetch(key: str, chrom: str, start: int, end: int) -> Optional[list[list[str]]]:
        tmpdir = tempfile.mkdtemp()
        try:
            local_tbi = os.path.join(tmpdir, "index.tbi")
            try:
                resp = client.get_object(Bucket=bucket, Key=key + ".tbi")
            except ClientError as e:
                if e.response.get("Error", {}).get("Code") in _MISSING_KEY_CODES:
                    return None
                raise
            with open(local_tbi, "wb") as fh:
                shutil.copyfileobj(resp["Body"], fh)
            url = client.generate_presigned_url("get_object", Params={"Bucket": bucket, "Key": key},
                                                ExpiresIn=PRESIGN_TTL_S)
            try:
                return indexed.fetch_region(url, local_tbi, chrom, start, end)
            except Exception as e:
                # pysam's message holds the presigned URL (credentials and session token in its
                # query string), and this text reaches users as a cohort row's warning.
                logger.warning("forest read of %s failed: %s: %s", key, type(e).__name__,
                               _QUERY_STRING_RE.sub("", _message(e)))
                raise RuntimeError(f"could not read {key}") from None
        finally:
            shutil.rmtree(tmpdir, ignore_errors=True)

    return ForestIO(
        get_run=lambda run_id: sgc_ma_results.get_sgc_ma_run(engine, run_id),
        get_munge_rows=lambda file_ids: sgc_munge_results.get_sgc_munge_results_for_files(engine, file_ids),
        read_json=read_json,
        fetch=fetch)
