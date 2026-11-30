"""Operator driver for an MR-MEGA test run: read one phenotype's inputs from QA (read-only), write the manifest to
the QA bucket, submit one Batch job. Runs on the operator's machine, never in the worker image.

    python -m sgc_mrmega.submit_mrmega_test --phenotype BMI --db-name dataregistry_qa --bucket dig-data-registry-qa
"""
import getpass
import json
import os
import secrets
import subprocess
from datetime import datetime, timezone
from itertools import groupby
from pathlib import Path

import boto3
import click

from sgc_mrmega.manifest import ManifestError, build_manifest, make_test_id
from sgc_mrmega.options import OptionsError, build_command, options_to_dict, parse_options
from sgc_mrmega.select import fetch_rows, select_inputs

QA_DB = "dataregistry_qa"
QA_BUCKET = "dig-data-registry-qa"
JOB_QUEUE = "sgc-gwas-qc-plots-queue"
JOB_DEFINITION = "sgc-gwas-mrmega-job"
TEST_PREFIX = "sgc/mrmega-test"
DOWNLOAD_DIR = "~/mrmega-test"    # outside the repo: results are multi-GB, and the repo root is the docker build context
AWS_REGION = os.getenv("AWS_REGION", "us-east-1")
JOB_SIZE = "16 vCPU, 120 GB memory (122880 MiB), 150 GiB ephemeral storage, 12 h timeout, 1 attempt"
_REPO = Path(__file__).resolve().parent.parent
_PACKAGE = "sgc_mrmega"    # the only directory the worker image copies


def check_target(db_name: str, bucket: str) -> None:
    if db_name != QA_DB or bucket != QA_BUCKET:
        raise click.UsageError(f"this test harness only runs against QA ({QA_DB}, {QA_BUCKET}); "
                               f"got db {db_name!r} and bucket {bucket!r}")


def restrict(files: list[dict], skipped: list[dict], file_ids: tuple[str, ...]) -> list[dict]:
    """The files named in file_ids (all of them when it is empty), in their selection order."""
    if not file_ids:
        return files
    selected = {f["file_id"] for f in files}
    reasons = {s["file_id"]: s["reason"] for s in skipped}
    problems = [f"file id {i!r} was skipped: {reasons[i]}" if i in reasons
                else f"file id {i!r} is not one of this phenotype's selectable files"
                for i in dict.fromkeys(file_ids) if i not in selected]
    if problems:
        raise click.UsageError("; ".join(problems))
    return [f for f in files if f["file_id"] in file_ids]


def memory_estimate_gb(files: list[dict]) -> tuple[float, float]:
    """A (low, high) guess at the peak memory: bytes per marker times the largest file's markers (all markers
    shared) or the sum (none shared). The distinct-marker count is not known until MR-MEGA has run."""
    bytes_per_marker = 16 * len(files) + 400
    sizes = [f["munge_n_out"] or 0 for f in files]
    return max(sizes, default=0) * bytes_per_marker / 1e9, sum(sizes) * bytes_per_marker / 1e9


def submit(*, manifest: dict, s3, batch, job_queue: str, job_definition: str) -> str:
    """Upload the manifest, submit the Batch job that runs it, and return the job id."""
    bucket, test_id = manifest["bucket"], manifest["test_id"]
    prefix = f"{TEST_PREFIX}/{test_id}/"
    key = f"{prefix}manifest.json"
    s3.put_object(Bucket=bucket, Key=key, Body=json.dumps(manifest, indent=2).encode(), ContentType="application/json")
    resp = batch.submit_job(
        jobName=f"sgc-mrmega-{test_id}", jobQueue=job_queue, jobDefinition=job_definition,
        parameters={"manifest": f"s3://{bucket}/{key}", "out-prefix": f"s3://{bucket}/{prefix}"},
        tags={"project": "sgc-mrmega-test", "test_id": test_id}, propagateTags=True)
    return resp["jobId"]


def git_sha() -> str:
    """HEAD of the repo this code is in, with -dirty when sgc_mrmega/ has a change (tracked, or untracked files in
    it). The worker image is built from that directory alone, so changes elsewhere don't make the run differ."""
    def git(*args):
        return subprocess.run(["git", *args], cwd=_REPO, capture_output=True, text=True, check=True).stdout.strip()
    return git("rev-parse", "HEAD") + ("-dirty" if git("status", "--porcelain", "--", _PACKAGE) else "")


def _engine(db_name: str):
    if os.getenv("DATA_REGISTRY_DB_CONNECTION"):
        raise click.UsageError("DATA_REGISTRY_DB_CONNECTION is set, which would make the database client read that "
                               "URL (say, local docker MySQL) instead of QA; unset DATA_REGISTRY_DB_CONNECTION so "
                               "the driver reads QA through Secrets Manager")
    os.environ["DATA_REGISTRY_DB_NAME"] = db_name
    from dataregistry.api.db import DataRegistryReadWriteDB
    return DataRegistryReadWriteDB().get_engine()


def _clients():
    return boto3.client("s3", region_name=AWS_REGION), boto3.client("batch", region_name=AWS_REGION)


def _show_files(files: list[dict], skipped: list[dict]) -> None:
    click.echo(f"{len(files)} files selected")
    for ancestry, group in groupby(files, key=lambda f: f["ancestry"]):
        group = list(group)
        click.echo(f"{ancestry}: {len(group)} files")
        for f in group:
            click.echo(f"  {f['file_id']}  {f['dataset']}  "
                       f"cases={f['cases']} controls={f['controls']} munge_n_out={f['munge_n_out']}")
    if skipped:
        click.echo(f"{len(skipped)} files skipped")
        for s in skipped:
            click.echo(f"  {s['file_id']}  {s['dataset']} ({s['ancestry']}): {s['reason']}")


@click.command()
@click.option("--phenotype", required=True, help="Upper-case phenotype code, e.g. BMI.")
@click.option("--db-name", required=True, help=f"Must be {QA_DB}.")
@click.option("--bucket", required=True, help=f"Must be {QA_BUCKET}.")
@click.option("--pc", type=int, default=None, help="Axes of genetic variation [3].")
@click.option("--input-mode", type=click.Choice(["qt", "or"]), default=None, help="Quantitative or odds-ratio [qt].")
@click.option("--gc/--no-gc", default=None, help="Genomic control on the inputs.")
@click.option("--gco/--no-gco", default=None, help="Genomic control on the output.")
@click.option("--threshold", type=float, default=None, help="MR-MEGA -t, the p-value threshold for showing direction.")
@click.option("--filter", "filters", multiple=True, help="MR-MEGA -f expression, e.g. INFO>0.4; repeatable.")
@click.option("--min-files", type=int, default=None, help="Fewest files to run [max(6, pc + 3)].")
@click.option("--file-id", "file_ids", multiple=True, help="Run only these selected files; repeatable.")
@click.option("--dry-run", is_flag=True, default=False, help="Show the selection and the test id; submit nothing.")
@click.option("--job-queue", default=JOB_QUEUE, show_default=True)
@click.option("--job-definition", default=JOB_DEFINITION, show_default=True)
def main(phenotype, db_name, bucket, pc, input_mode, gc, gco, threshold, filters, min_files, file_ids, dry_run,
         job_queue, job_definition):
    check_target(db_name, bucket)
    now = datetime.now(timezone.utc)
    try:
        test_id = make_test_id(phenotype, now, secrets.token_hex(2))    # before any query: it validates phenotype
    except ManifestError as e:
        raise click.UsageError(str(e)) from e
    given = {"pc": pc, "input_mode": input_mode, "gc": gc, "gco": gco, "threshold": threshold,
             "filters": list(filters) or None, "min_files": min_files}
    try:
        opts = parse_options({k: v for k, v in given.items() if v is not None})
    except OptionsError as e:
        raise click.UsageError(str(e)) from e

    files, skipped = select_inputs(fetch_rows(_engine(db_name), phenotype))
    files = restrict(files, skipped, file_ids)

    _show_files(files, skipped)
    click.echo(f"options: {json.dumps(options_to_dict(opts))}")
    click.echo(f"command: {' '.join(build_command(opts, 'MR-MEGA', 'mrmega.in', 'mrmega'))}")
    low, high = memory_estimate_gb(files)
    click.echo(f"memory estimate: {low:.1f}-{high:.1f} GB (distinct-marker count is only known after the run)")
    click.echo(f"job size: {JOB_SIZE}")
    if len(files) < opts.min_files:
        click.echo(f"{len(files)} files; need at least {opts.min_files}")
        raise click.exceptions.Exit(2)

    try:
        manifest = build_manifest(test_id=test_id, phenotype=phenotype, bucket=bucket, source_db=db_name,
                                  created_by=getpass.getuser(), git_sha=git_sha(), created_at=now, options=opts,
                                  files=files, skipped=skipped)
    except ManifestError as e:      # e.g. the files were munged with different thresholds
        raise click.UsageError(str(e)) from e
    if dry_run:
        click.echo(f"dry run, nothing submitted; test id {test_id}")
        return
    s3, batch = _clients()
    job_id = submit(manifest=manifest, s3=s3, batch=batch, job_queue=job_queue, job_definition=job_definition)
    out = f"s3://{bucket}/{TEST_PREFIX}/{test_id}/"
    click.echo(f"submitted job {job_id} (test id {test_id})")
    click.echo(f"  status:   aws batch describe-jobs --jobs {job_id}")
    click.echo(f"  download: aws s3 cp --recursive {out} {DOWNLOAD_DIR}/{test_id}/")
    click.echo(f"  clean up: aws s3 rm --recursive {out}")


if __name__ == "__main__":
    main()
