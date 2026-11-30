"""Pick one phenotype's ancestry-stratified MR-MEGA inputs. Driver-only: it imports sgc_ma.select (and so
sqlalchemy), which the Batch worker never does."""
from sqlalchemy import text

from sgc_ma.select import _SQL, include_file, is_munged, not_ignored, resolve_target
from sgc_mrmega.manifest import FILE_KEYS

ANCESTRIES = ("EUR", "EAS", "SAS", "MID", "AFR", "AMR")


def skip_reason(row: dict) -> str | None:
    """Why this candidate file can't go into MR-MEGA, or None when it can. The first failing check wins."""
    if not include_file(row):
        return f"genome build {row.get('genome_build')!r} is not GRCh38"
    if not not_ignored(row):
        return f"on MA ignore list: {row['ignore_reason']}"
    if not is_munged(row):
        return "not munged"
    if not row.get("munge_has_eaf"):  # MySQL gives 0, 1 or None
        return "munged file has no EAF"
    return None


def _skipped(row: dict, reason: str) -> dict:
    return {"file_id": row["file_id"], "dataset": row["dataset"], "cohort": row["cohort"],
            "ancestry": row["ancestry"], "reason": reason}


def _num(value, kind):
    return None if value is None else kind(value)


def _file(row: dict) -> dict:
    file = {key: row[key] for key in FILE_KEYS}
    for key in ("cases", "controls", "munge_n_out"):
        file[key] = _num(file[key], int)
    for key in ("munge_maf_min", "munge_info_min"):
        file[key] = _num(file[key], float)
    return file


def select_inputs(rows: list[dict]) -> tuple[list[dict], list[dict]]:
    """Split the phenotype's rows into (files to run, skipped entries). Only the six ancestries at sex 'All'
    are candidates; other rows are neither. One file per cohort per ancestry, as for the METAL meta-analysis: a
    cohort with several eligible files in an ancestry is skipped in that ancestry."""
    eligible, skipped = [], []
    for row in rows:
        if row.get("ancestry") not in ANCESTRIES or row.get("sex") != "All":
            continue
        reason = skip_reason(row)
        if reason is None:
            eligible.append(row)
        else:
            skipped.append(_skipped(row, reason))
    selected = []
    for ancestry in ANCESTRIES:
        chosen, ambiguous = resolve_target(eligible, ancestry, "All")
        selected += chosen
        for warning in ambiguous:
            reason = f"cohort has {warning['n_candidates']} eligible {ancestry} files; none chosen"
            skipped += [_skipped(r, reason) for r in eligible
                        if r["ancestry"] == ancestry and r["cohort_id"] == warning["cohort_id"]]
    selected.sort(key=lambda r: (ANCESTRIES.index(r["ancestry"]), r["dataset"], r["file_id"]))
    return [_file(r) for r in selected], skipped


def fetch_rows(engine, phenotype: str) -> list[dict]:
    with engine.connect() as c:
        return [dict(r._mapping) for r in c.execute(text(_SQL), {"phenotype": phenotype})]
