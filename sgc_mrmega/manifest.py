"""The test-run manifest: the JSON the local driver writes to S3 and the Batch worker treats as its whole input."""
import math
import re
from datetime import datetime, timezone

from sgc_mrmega.options import MrMegaOptions, OptionsError, options_to_dict, parse_options

SCHEMA_VERSION = 1
FILE_KEYS = ("file_id", "dataset", "cohort", "ancestry", "cases", "controls",
             "munge_s3_key", "munge_maf_min", "munge_info_min", "munge_n_out")
_PHENOTYPE = re.compile(r"[A-Z0-9_]+")
_SUFFIX = re.compile(r"[0-9a-f]{4}")
_THRESHOLDS = ("munge_maf_min", "munge_info_min")


class ManifestError(ValueError):
    pass


def make_test_id(phenotype: str, now: datetime, suffix: str) -> str:
    if not _PHENOTYPE.fullmatch(phenotype):
        raise ManifestError(f"phenotype must be upper-case letters, digits and underscores, got {phenotype!r}")
    if not _SUFFIX.fullmatch(suffix):
        raise ManifestError(f"suffix must be 4 lower-case hex digits, got {suffix!r}")
    return f"{phenotype}-{now:%Y%m%dT%H%M%S}-{suffix}"


def _utc_iso(moment: datetime) -> str:
    """ISO-8601 in UTC to the second; a naive datetime is taken to already be UTC."""
    moment = moment.replace(tzinfo=timezone.utc) if moment.tzinfo is None else moment.astimezone(timezone.utc)
    return moment.isoformat(timespec="seconds")


def build_manifest(*, test_id: str, phenotype: str, bucket: str, source_db: str, created_by: str, git_sha: str,
                   created_at: datetime, options: MrMegaOptions, files: list[dict], skipped: list[dict]) -> dict:
    manifest = {"schema_version": SCHEMA_VERSION, "test_id": test_id, "phenotype": phenotype, "bucket": bucket,
                "source_db": source_db, "created_at": _utc_iso(created_at), "created_by": created_by,
                "git_sha": git_sha, "options": options_to_dict(options),
                "files": [{k: f[k] for k in FILE_KEYS if k in f} for f in files], "skipped": skipped}
    validate_manifest(manifest)
    return manifest


def validate_manifest(m: dict) -> tuple[MrMegaOptions, list[dict]]:
    """Check a manifest is runnable; returns its parsed options and its files."""
    if not isinstance(m, dict):
        raise ManifestError("manifest must be a JSON object")
    version = m.get("schema_version")
    if type(version) is not int or version != SCHEMA_VERSION:
        raise ManifestError(f"schema_version must be {SCHEMA_VERSION}, got {version!r}")
    raw_options = m.get("options")
    if not isinstance(raw_options, dict):
        raise ManifestError(f"options must be an object, got {raw_options!r}")
    try:
        opts = parse_options(raw_options)
    except OptionsError as e:
        raise ManifestError(f"invalid options: {e}") from e
    files = m.get("files")
    if not isinstance(files, list) or not files or not all(isinstance(f, dict) for f in files):
        raise ManifestError("files must be a non-empty list of objects")
    for i, f in enumerate(files):
        for key in FILE_KEYS:
            if key not in f:
                raise ManifestError(f"files[{i}] is missing {key}")
        if not isinstance(f["munge_s3_key"], str) or not f["munge_s3_key"]:
            raise ManifestError(f"files[{i}] munge_s3_key must be a non-empty string, got {f['munge_s3_key']!r}")
    seen = set()
    for f in files:
        if f["file_id"] in seen:
            raise ManifestError(f"duplicate file_id {f['file_id']!r}")
        seen.add(f["file_id"])
    if len(files) < opts.min_files:
        raise ManifestError(f"need at least {opts.min_files} files, got {len(files)}")
    for key in _THRESHOLDS:
        values = [f[key] for f in files]
        if any(isinstance(v, bool) or not isinstance(v, (int, float)) for v in values):
            raise ManifestError(f"{key} must be a number on every file, got {sorted({repr(v) for v in values})}")
        if not all(math.isclose(v, values[0], rel_tol=1e-9) for v in values):
            raise ManifestError(f"{key} must be the same on every file, got {sorted(set(values))}")
    return opts, files


def parse_s3_uri(uri: str) -> tuple[str, str]:
    """Split s3://bucket/key into (bucket, key)."""
    if not isinstance(uri, str) or not uri.startswith("s3://"):
        raise ManifestError(f"expected an s3://bucket/key URI, got {uri!r}")
    bucket, _, key = uri[len("s3://"):].partition("/")
    if not bucket or not key:
        raise ManifestError(f"s3 URI needs both a bucket and a key, got {uri!r}")
    return bucket, key
