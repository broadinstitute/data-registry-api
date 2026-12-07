"""One-off: convert the SGC outputs that already exist on QA into the position-indexed layout the
forest-plot lookup (GET /sgc/forest) reads. QA ONLY. Nothing here runs against prod.

New munge and METAL runs already write indexed outputs (tabix-indexed ``standardised.tsv.gz`` plus
``.tbi``; ``metal.pos.tsv.gz`` plus ``.tbi`` with ``"forest_index"`` in summary.json). This converts
the older ones without re-running any worker:

* munge: each SUCCEEDED file without ``standardised.tsv.gz.tbi`` is downloaded, its rows are
  regrouped by contig (canonical order: 1..22, X, Y, then others by name) and stable-sorted by
  Position within each contig, rewritten as BGZF with a tabix index, and uploaded over the same key.
  The input rows may be in any order: ``sgc_munge`` 1.0 kept input order, so its contigs are
  interleaved. Before anything is uploaded the script proves the content is unchanged: the
  sorted-content md5 (``zcat | tail -n +2 | LC_ALL=C sort | md5sum``) of the original and of the new
  file must be equal. Only the row order and the compression framing change. munge.json gains
  ``"tabix": {"seq_col": 2, "pos_col": 3, "skip": 1}``.
* METAL: each SUCCEEDED run whose ``meta_s3_key`` ends in ``metal.tbl.gz`` and has no
  ``metal.pos.tsv.gz.tbi`` beside it gets ``metal.pos.tsv.gz`` and that ``.tbi`` built from
  ``metal.tbl.gz`` (which is not touched); summary.json gains ``"forest_index": "metal.pos.tsv.gz"``. A
  succeeded run whose ``summary_json_s3_key`` is null cannot be converted: it is skipped and reported.

Upload order matters. Each action uploads the data file, then the JSON that advertises the index
(munge.json / summary.json), and the ``.tbi`` LAST. The ``.tbi`` is also the marker the plan looks for
(``standardised.tsv.gz.tbi`` for munge, ``metal.pos.tsv.gz.tbi`` for METAL), so an action that dies
part-way has no ``.tbi`` and is planned again by the next run.

Usage. Run it from the repo root with ``PYTHONPATH=.`` (the script imports ``sgc_ma``, ``sgc_munge``,
``sgc_metal`` and ``dataregistry`` from the repo). A dry run, which only reads the database and does
S3 HEAD requests, is the default:

    PYTHONPATH=. python scripts/sgc/index_existing_outputs.py \\
        --bucket dig-data-registry-qa --db-name dataregistry_qa
    PYTHONPATH=. python scripts/sgc/index_existing_outputs.py \\
        --bucket dig-data-registry-qa --db-name dataregistry_qa --work-dir <dir> --execute

``--work-dir`` needs room for a few copies of the largest file (a METAL .tbl is about 5 GB plain).

Re-running: files whose ``.tbi`` marker exists are skipped, and an interrupted action is redone from the
start (its data and JSON uploads are idempotent), so re-run after any failure until the plan is empty.

DO NOT run this while QA munge or meta-analysis jobs are active. It overwrites ``standardised.tsv.gz`` in
place, so a re-munge that finishes between this script's download and its upload would be silently
replaced by the converted old content (and METAL reads these files).

The QA guard: the script refuses, before it builds an engine or an S3 client, unless the bucket is
``dig-data-registry-qa``, the database is ``dataregistry_qa`` and ``DATA_REGISTRY_DB_CONNECTION`` is NOT
set (dataregistry/api/db.py lets that variable override the database name entirely, so a prod URL in it
would bypass ``--db-name``). It then checks the engine really points at ``dataregistry_qa``.
"""
import gzip
import json
import os
import shutil
import subprocess
import tempfile
from contextlib import ExitStack
from typing import Callable

import boto3
import click
from botocore.exceptions import ClientError

from dataregistry.api.db import DataRegistryReadWriteDB
from dataregistry.api.sgc_ma_results import get_sgc_ma_results
from dataregistry.api.sgc_munge_results import list_sgc_munge_results
from sgc_ma import indexed
from sgc_metal.pos_index import FOREST_INDEX_NAME, write_pos_index
from sgc_metal.run_metal import CONTENT_TYPES
from sgc_munge import munge as munge_worker

QA_BUCKET = "dig-data-registry-qa"
QA_DB = "dataregistry_qa"
S3_REGION = "us-east-1"

_MISSING_KEY_CODES = frozenset({"404", "NoSuchKey", "NotFound"})
_SORT_MEMORY = "1G"
_MUNGED_NAME = "standardised.tsv.gz"
_METAL_TBL_NAME = "metal.tbl.gz"


class ContentMismatchError(RuntimeError):
    """The re-indexed munge file does not hold exactly the original's rows."""


# ---------------------------------------------------------------------------------------------
# Local file work
# ---------------------------------------------------------------------------------------------

def _utf8(path: str, mode: str, opener=open):
    # surrogateescape + newline="\n": every byte round-trips and only "\n" ends a line
    return opener(path, mode, encoding="utf-8", errors="surrogateescape", newline="\n")


def reindex_munged(src_gz: str, out_dir: str) -> tuple[str, str]:
    """Rewrite a munged file as out_dir/standardised.tsv.gz plus ``.tbi``: BGZF, indexed, with the
    contigs in ``indexed.contig_rank`` order (1..22, X, Y, then any others by name) and each contig's
    rows stable-sorted by Position. Returns (data_path, tbi_path).

    The rows may be in any order (sgc_munge 1.0 kept the input order, so its contigs are interleaved).
    The source is streamed once, each row going to a per-contig temp file in a private temp dir under
    out_dir; the output is then written one contig at a time, so one contig's lines are in memory at a
    time. Rows at one position keep their file order, the header line is copied unchanged and every
    row keeps its bytes. The temp dir is always removed. Raises ValueError when the header does not
    have Chromosome and Position in columns 2 and 3 or when a row is too short."""
    seq_col, pos_col = munge_worker.TABIX_LAYOUT["seq_col"], munge_worker.TABIX_LAYOUT["pos_col"]
    os.makedirs(out_dir, exist_ok=True)
    out_gz = os.path.join(out_dir, _MUNGED_NAME)
    if os.path.realpath(out_gz) == os.path.realpath(src_gz):
        raise ValueError(f"out_dir would overwrite the source file: {src_gz}")
    tmp = tempfile.mkdtemp(prefix="reindex_", dir=out_dir)
    try:
        parts = {}                                                  # contig -> its plain temp file
        with ExitStack() as open_parts, _utf8(src_gz, "rt", gzip.open) as fin:
            header = fin.readline()
            columns = header.rstrip("\r\n").split("\t")
            if columns[seq_col - 1:pos_col] != ["Chromosome", "Position"]:
                raise ValueError(f"unexpected header (want Chromosome, Position in columns "
                                 f"{seq_col} and {pos_col}): {columns}")
            writers = {}
            for n, line in enumerate(fin, start=2):
                fields = line.split("\t", pos_col)
                if len(fields) < pos_col:
                    raise ValueError(f"line {n}: expected at least {pos_col} tab-separated fields")
                chrom = fields[seq_col - 1]
                if chrom not in writers:
                    parts[chrom] = os.path.join(tmp, f"contig_{len(parts)}.tsv")
                    writers[chrom] = open_parts.enter_context(_utf8(parts[chrom], "w"))
                writers[chrom].write(line if line.endswith("\n") else line + "\n")
        plain = os.path.join(tmp, "standardised.tsv")
        with _utf8(plain, "w") as fout:
            fout.write(header if header.endswith("\n") else header + "\n")
            for chrom in sorted(parts, key=indexed.contig_rank):
                with _utf8(parts[chrom], "r") as fin:
                    lines = fin.readlines()
                os.remove(parts[chrom])                             # frees the disk before the next contig
                indexed.sort_by_position(lines, pos_col=pos_col)    # stable: ties keep file order
                fout.writelines(lines)
        tbi = indexed.bgzip_and_index(plain, out_gz, seq_col=seq_col, pos_col=pos_col)
    finally:
        shutil.rmtree(tmp, ignore_errors=True)
    return out_gz, tbi


def sorted_content_md5(gz_path: str, tmp_dir: str | None = None) -> str:
    """md5 hex digest of the file's data rows (header excluded) sorted bytewise, i.e.
    ``gzip -dc F | tail -n +2 | LC_ALL=C sort | md5sum``. Two files with the same rows in any order
    (and any BGZF/gzip framing) give the same digest. The sort runs on disk (scratch in tmp_dir, else
    the system default). Raises RuntimeError when any stage of the pipeline fails."""
    sort_cmd = ["sort", "-S", _SORT_MEMORY] + (["-T", tmp_dir] if tmp_dir else [])
    stages = [("gzip", ["gzip", "-dc", gz_path], {}),
              ("tail", ["tail", "-n", "+2"], {}),
              ("sort", sort_cmd, {"LC_ALL": "C"}),
              ("md5sum", ["md5sum"], {})]
    procs = []
    with tempfile.TemporaryFile() as errors:
        try:
            upstream = None
            for name, cmd, extra_env in stages:
                proc = subprocess.Popen(cmd, stdin=upstream.stdout if upstream else subprocess.DEVNULL,
                                        stdout=subprocess.PIPE, stderr=errors, env={**os.environ, **extra_env})
                if upstream is not None:
                    upstream.stdout.close()                         # so a dead reader breaks the pipe
                procs.append((name, proc))
                upstream = proc
            output = upstream.stdout.read()
            upstream.stdout.close()
            codes = [(name, proc.wait()) for name, proc in procs]
        except BaseException:
            for _, proc in procs:
                proc.kill()
            for _, proc in procs:
                proc.wait()
            raise
        errors.seek(0)
        stderr = errors.read().decode("utf-8", "replace").strip()
    for name, code in codes:
        if code != 0:
            raise RuntimeError(f"{name} failed (exit {code}) while hashing {gz_path}: {stderr}")
    return output.split()[0].decode("ascii")


def _read_json_object(path: str, key: str) -> dict:
    with open(path) as fh:
        obj = json.load(fh)
    if not isinstance(obj, dict):
        raise ValueError(f"{key} is not a JSON object")
    return obj


def _write_json(path: str, obj: dict) -> None:
    with open(path, "w") as fh:
        json.dump(obj, fh, indent=2)


# ---------------------------------------------------------------------------------------------
# Planning
# ---------------------------------------------------------------------------------------------

def _sibling(key: str, name: str) -> str:
    """The key of `name` in the same S3 'directory' as `key`."""
    prefix, slash, _ = key.rpartition("/")
    return prefix + slash + name


def s3_exists(s3, bucket: str) -> Callable[[str], bool]:
    """exists(key) for plan_actions: an S3 HEAD. 404/NoSuchKey/NotFound is False; any other error
    (403, throttling, ...) propagates rather than being read as 'missing'."""
    def exists(key: str) -> bool:
        try:
            s3.head_object(Bucket=bucket, Key=key)
        except ClientError as e:
            if e.response.get("Error", {}).get("Code") in _MISSING_KEY_CODES:
                return False
            raise
        return True
    return exists


def plan_actions(munge_rows: list[dict], ma_runs: list[dict], exists: Callable[[str], bool],
                 skipped: list[str] | None = None) -> list[dict]:
    """What still needs converting: a munge action for each SUCCEEDED munge row whose ``<key>.tbi`` does
    not exist, then a metal action for each SUCCEEDED run whose ``meta_s3_key`` ends in
    ``metal.tbl.gz`` (older runs have no METAL table) and has no ``metal.pos.tsv.gz.tbi`` beside it.
    The ``.tbi`` is the last file an action uploads, so an interrupted action is planned again.

    A SUCCEEDED METAL run with no ``summary_json_s3_key`` cannot be converted (there is no summary.json
    to advertise the index in): it is left out without any S3 call, and a message for it is appended to
    `skipped` when that list is given."""
    actions = []
    for row in munge_rows:
        key = row.get("standardised_s3_key")
        if row.get("status") != "SUCCEEDED" or not key:
            continue
        if not exists(key + ".tbi"):
            actions.append({"kind": "munge", "file_id": row["file_id"], "key": key})
    for run in ma_runs:
        meta_key = run.get("meta_s3_key") or ""
        if run.get("status") != "SUCCEEDED" or not meta_key.endswith(_METAL_TBL_NAME):
            continue
        summary_key = run.get("summary_json_s3_key")
        if not summary_key:
            if skipped is not None:
                skipped.append(f"skipped run {run['id']}: no summary_json_s3_key")
            continue
        if not exists(_sibling(meta_key, FOREST_INDEX_NAME) + ".tbi"):
            actions.append({"kind": "metal", "run_id": run["id"], "meta_key": meta_key,
                            "summary_key": summary_key})
    return actions


# ---------------------------------------------------------------------------------------------
# Execution
# ---------------------------------------------------------------------------------------------

def _upload_metal_file(s3, local_path: str, bucket: str, key: str) -> None:
    """Same content types the METAL worker uses (sgc_metal.run_metal._upload)."""
    content_type = CONTENT_TYPES.get(os.path.splitext(key)[1])
    s3.upload_file(local_path, bucket, key, ExtraArgs={"ContentType": content_type} if content_type else None)


def convert_munge(s3, bucket: str, action: dict, work_dir: str) -> None:
    """Re-sort, index and re-upload one munged file in place, after proving its content is unchanged.

    Everything that can fail runs before the first upload: both downloads (munge.json is read now,
    not after the data is overwritten), the re-index and the md5 comparison. The uploads then go
    data, munge.json, ``.tbi``: the ``.tbi`` is the marker plan_actions looks for, so it goes last and
    a crash anywhere before it leaves the file to be redone (the first two uploads are idempotent)."""
    key, file_id = action["key"], action["file_id"]
    json_key = _sibling(key, "munge.json")
    scratch = tempfile.mkdtemp(prefix=f"munge_{file_id}_", dir=work_dir)
    try:
        original = os.path.join(scratch, "original", _MUNGED_NAME)
        os.makedirs(os.path.dirname(original))
        click.echo(f"  downloading {key}")
        s3.download_file(bucket, key, original)
        json_local = os.path.join(scratch, "munge.json")
        s3.download_file(bucket, json_key, json_local)
        munge_json = _read_json_object(json_local, json_key)

        click.echo("  hashing the original")
        before = sorted_content_md5(original, tmp_dir=scratch)
        click.echo("  sorting and indexing")
        data, tbi = reindex_munged(original, os.path.join(scratch, "indexed"))
        click.echo("  hashing the re-indexed file")
        after = sorted_content_md5(data, tmp_dir=scratch)
        if before != after:
            raise ContentMismatchError(
                f"munge {file_id}: the re-indexed file's sorted-content md5 ({after}) differs from the "
                f"original's ({before}); nothing was uploaded for this file")

        click.echo(f"  content identical (md5 {before}); uploading")
        munge_worker._upload(s3, data, bucket, key)                   # data first,
        munge_json["tabix"] = dict(munge_worker.TABIX_LAYOUT)
        _write_json(json_local, munge_json)
        munge_worker._upload(s3, json_local, bucket, json_key)        # then the JSON that advertises it,
        munge_worker._upload(s3, tbi, bucket, key + ".tbi")           # the index (the done marker) last
    finally:
        shutil.rmtree(scratch, ignore_errors=True)


def convert_metal(s3, bucket: str, action: dict, work_dir: str) -> None:
    """Build and upload metal.pos.tsv.gz plus its ``.tbi`` for one run, then add ``forest_index`` to
    its summary.json. metal.tbl.gz is only read. As for munge, summary.json is read before any upload
    and the uploads go data, summary.json, ``.tbi`` (the done marker) last."""
    run_id, meta_key, summary_key = action["run_id"], action["meta_key"], action["summary_key"]
    pos_key = _sibling(meta_key, FOREST_INDEX_NAME)
    scratch = tempfile.mkdtemp(prefix=f"metal_{run_id}_", dir=work_dir)
    try:
        tbl = os.path.join(scratch, _METAL_TBL_NAME)
        click.echo(f"  downloading {meta_key}")
        s3.download_file(bucket, meta_key, tbl)
        summary_local = os.path.join(scratch, "summary.json")
        s3.download_file(bucket, summary_key, summary_local)
        summary = _read_json_object(summary_local, summary_key)

        click.echo("  sorting and indexing")
        data, tbi = write_pos_index(tbl, os.path.join(scratch, "indexed"), scratch)

        click.echo("  uploading")
        _upload_metal_file(s3, data, bucket, pos_key)                 # data first,
        summary["forest_index"] = FOREST_INDEX_NAME
        _write_json(summary_local, summary)
        _upload_metal_file(s3, summary_local, bucket, summary_key)    # then the JSON that advertises it,
        _upload_metal_file(s3, tbi, bucket, pos_key + ".tbi")         # its index (the done marker) last
    finally:
        shutil.rmtree(scratch, ignore_errors=True)


# ---------------------------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------------------------

def _refuse(reason: str):
    raise click.ClickException(f"refusing to run: {reason}")


@click.command()
@click.option("--bucket", required=True, help=f"must be {QA_BUCKET}")
@click.option("--db-name", required=True, help=f"must be {QA_DB}")
@click.option("--work-dir", type=click.Path(file_okay=False), default=None,
              help="scratch directory for downloads (required with --execute; needs room for a few "
                   "copies of the largest file)")
@click.option("--execute", is_flag=True, help="convert and upload; without it only the plan is printed")
def main(bucket, db_name, work_dir, execute):
    """Convert existing QA munge and METAL outputs to their position-indexed layout (dry run by default)."""
    if bucket != QA_BUCKET:
        _refuse(f"--bucket must be {QA_BUCKET!r} (QA only), got {bucket!r}")
    if db_name != QA_DB:
        _refuse(f"--db-name must be {QA_DB!r} (QA only), got {db_name!r}")
    if "DATA_REGISTRY_DB_CONNECTION" in os.environ:
        _refuse("DATA_REGISTRY_DB_CONNECTION is set in the environment; it overrides the database name "
                "entirely and could point anywhere; unset it and run again")
    if execute and not work_dir:
        raise click.UsageError("--work-dir is required with --execute")

    os.environ["DATA_REGISTRY_DB_NAME"] = db_name
    engine = DataRegistryReadWriteDB().get_engine()
    if engine.url.database != QA_DB:
        engine.dispose()
        _refuse(f"the database engine points at {engine.url.database!r}, not {QA_DB!r}")

    s3 = boto3.client("s3", region_name=S3_REGION)
    skipped = []
    actions = plan_actions(list_sgc_munge_results(engine), get_sgc_ma_results(engine), s3_exists(s3, bucket),
                           skipped)
    n_munge = sum(a["kind"] == "munge" for a in actions)
    counts = f"{n_munge} munge, {len(actions) - n_munge} metal"
    skipped_note = f" ({len(skipped)} run(s) skipped, see above)" if skipped else ""
    for line in skipped:
        click.echo(line)

    if not execute:
        for a in actions:
            click.echo(f"munge {a['file_id']} {a['key']}" if a["kind"] == "munge"
                       else f"metal {a['run_id']} {a['meta_key']}")
        click.echo(f"dry run: {counts} to convert{skipped_note}; nothing was downloaded or uploaded "
                   "(re-run with --execute to convert)")
        return

    os.makedirs(work_dir, exist_ok=True)
    for i, a in enumerate(actions, start=1):
        label = f"{a['kind']} {a['file_id'] if a['kind'] == 'munge' else a['run_id']}"
        click.echo(f"[{i}/{len(actions)}] {label}")
        if a["kind"] == "munge":
            convert_munge(s3, bucket, a, work_dir)
        else:
            convert_metal(s3, bucket, a, work_dir)
        click.echo(f"[{i}/{len(actions)}] {label}: done")
    click.echo(f"done: converted {counts}{skipped_note}")


if __name__ == "__main__":
    main()
