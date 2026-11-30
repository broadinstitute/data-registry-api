"""Batch worker for the MR-MEGA test run: manifest in, results and summary.json out to an S3 prefix, no database.

The point of the run is to measure memory, runtime and cost on real data, so the measurements survive failures:
every step records its timing in summary["steps"], a failed tool's metrics are kept, and a failed run still
uploads a FAILED summary.json with whichever logs exist. The raw MR-MEGA result is uploaded before fixP.r runs,
and stays there if a later step fails. Only a container the kernel kills outright leaves no summary.

Work layout (work_dir):
    munged/<name>.tsv.gz       downloaded munged files (each deleted once converted)
    inputs/<name>.tsv          MR-MEGA input files (the directory is removed once MR-MEGA has exited 0)
    mrmega.in                  the input list: relative inputs/... paths, manifest order
    mrmega.result, .log        MR-MEGA's outputs (cwd=work_dir, -o mrmega); mrmega.stdout is its console output
    mrmega.result.fixedP       fixP.r's output; fixp.stdout is its console output
    mrmega.result.raw.gz       the checkpoint upload (the local copy is deleted once uploaded); mrmega.result.gz
                               is the fixP output that is uploaded last
    summary.json
"""
import contextlib
import gzip
import json
import os
import re
import resource
import shutil
import signal
import subprocess
import tempfile
import time
from concurrent.futures import ProcessPoolExecutor

import boto3
import click

from sgc_mrmega import mrmega
from sgc_mrmega.convert import convert_file
from sgc_mrmega.manifest import ManifestError, parse_s3_uri, validate_manifest
from sgc_mrmega.options import build_command, options_to_dict
from sgc_mrmega.summarize import estimate_cost_usd, summarize_results, task_limits

GIT_SHA_FILE = "/usr/local/share/sgc_mrmega_git_sha.txt"

_CONTENT_TYPES = {".json": "application/json", ".gz": "application/gzip"}   # anything else is text/plain
_LOG_NAMES = ("mrmega.in", "mrmega.log", "mrmega.stdout", "fixp.stdout")
_FIXP_PEAK_NOTE = "RUSAGE_CHILDREN max over all children so far; equals MR-MEGA's peak when R peaked lower"
_NO_MARKERS = "no markers analysed: every marker was in fewer than pc+3 files or collinear"
_PROGRESS = "[mrmega]"      # prefix of the one-line step progress messages, so `grep '\[mrmega\]'` finds them


class RunFailed(RuntimeError):
    """The run ended FAILED; its summary.json was written and uploaded first."""


def _raise_on_sigterm(signum, frame):
    raise RuntimeError("terminated by SIGTERM (Batch timeout or Spot reclaim)")


def _children_peak_rss_mb() -> float:
    """RUSAGE_CHILDREN's peak (KiB on Linux) as mrmega.run_tool reports it: the max over every child waited for."""
    return round(resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss / 1024, 1)


class _Steps:
    """Times each step into `steps` and remembers the one that ran last, which is the one that failed. Each step
    also prints a start line and an end line (`[mrmega] done <step> <s>s peak_rss_mb=<n>`, or `[mrmega] failed
    <step> <ErrorType> ...`), the only sign of progress in the log until the run ends."""

    def __init__(self, steps: dict):
        self.steps, self.current = steps, None

    @contextlib.contextmanager
    def __call__(self, name: str, tool: bool = False):
        """tool=True marks a step that runs MR-MEGA or fixP, whose peak memory must survive any failure."""
        started = time.monotonic()
        record = self.steps[name] = {"elapsed_s": None}
        self.current = name
        click.echo(f"{_PROGRESS} start {name}")     # the run is hours long: the log is how the operator follows it
        failure = "interrupted"     # what an exit that is not an Exception (say KeyboardInterrupt) leaves behind
        try:
            yield record
            failure = None
        except Exception as e:
            failure = type(e).__name__
            if isinstance(e, mrmega.ToolError):
                record.update(e.metrics)    # the timing and peak memory of a tool that failed are still the measurement
            if tool and "peak_rss_mb" not in record:
                # SIGTERM raises out of subprocess.run, which has already killed and reaped the child, so the
                # exception carries no metrics; the child's peak is nevertheless in RUSAGE_CHILDREN by now
                record["peak_rss_mb"] = _children_peak_rss_mb()
            raise
        finally:
            record["elapsed_s"] = round(time.monotonic() - started, 1)    # the step's, not the tool's
            outcome = f"done {name}" if failure is None else f"failed {name} {failure}"
            click.echo(f"{_PROGRESS} {outcome} {record['elapsed_s']}s peak_rss_mb={_children_peak_rss_mb()}")


def _image_git_sha() -> str | None:
    try:
        with open(GIT_SHA_FILE) as f:
            return f.read().strip() or None
    except OSError:
        return None


def _new_summary(manifest) -> dict:
    m = manifest if isinstance(manifest, dict) else {}
    return {"status": "RUNNING", "error": None, "failed_step": None,
            "test_id": m.get("test_id"), "phenotype": m.get("phenotype"),
            "git_sha_image": _image_git_sha(), "git_sha_manifest": m.get("git_sha"),
            "versions": None, "options": None, "command": None,
            "n_files": None, "total_cases": None, "total_controls": None, "files": [],
            "pc_markers": None, "steps": {}, "results": None, "task_limits": None,
            "wall_s": None, "cost_estimate_usd": None}


def _total(files: list[dict], key: str) -> int | float:
    return sum(f[key] for f in files if f[key] is not None)


def _validate(manifest, summary: dict):
    """validate_manifest plus the top-level strings the worker itself uses; fills the summary from the manifest."""
    opts, files = validate_manifest(manifest)
    for key in ("bucket", "test_id"):
        if not isinstance(manifest.get(key), str) or not manifest[key]:
            raise ManifestError(f"manifest {key} must be a non-empty string, got {manifest.get(key)!r}")
    summary.update(
        options=options_to_dict(opts), n_files=len(files),
        total_cases=_total(files, "cases"), total_controls=_total(files, "controls"),
        files=[{"file_id": f["file_id"], "dataset": f["dataset"], "ancestry": f["ancestry"], "cases": f["cases"],
                "controls": f["controls"], "rows_in": None, "rows_out": None, "dropped": None, "lambda": None,
                "pcs": None} for f in files],
        versions=mrmega.tool_versions(), task_limits=task_limits())
    return opts, files


def _input_name(f: dict) -> str:
    dataset = re.sub(r"[^A-Za-z0-9_-]", "_", str(f["dataset"]))
    return f"{f['ancestry']}_{dataset}_{f['file_id']}.tsv"


def _convert_all(jobs: list[tuple[str, str]], input_mode: str, workers: int) -> list[dict]:
    """convert_file over (src_gz, dst_tsv) jobs, in a process pool when workers > 1; stats in job order. Each
    src_gz is deleted once converted."""
    stats = []
    if workers <= 1:
        for src, dst in jobs:
            stats.append(convert_file(src, dst, input_mode))
            os.remove(src)
        return stats
    pool = ProcessPoolExecutor(workers)
    try:
        futures = [pool.submit(convert_file, src, dst, input_mode) for src, dst in jobs]
        for future, (src, _) in zip(futures, jobs):
            stats.append(future.result())
            os.remove(src)
    except BaseException:
        pool.shutdown(wait=False, cancel_futures=True)     # don't hold up the failure summary for queued files
        raise
    pool.shutdown()
    return stats


def _gzip(src: str, dst: str, workers: int) -> None:
    """src -> dst as gzip: pigz on `workers` threads when it is installed (the results are many GB), else the
    gzip module at level 6 (pigz's default too)."""
    if shutil.which("pigz"):
        with open(dst, "wb") as out:
            subprocess.run(["pigz", "-c", "-p", str(workers), src], stdout=out, check=True)
    else:
        with open(src, "rb") as f_in, gzip.open(dst, "wb", compresslevel=6) as f_out:
            shutil.copyfileobj(f_in, f_out)


def _read_text(path: str) -> str:
    try:
        with open(path, errors="replace") as f:
            return f.read()
    except FileNotFoundError:
        return ""


def _read_mrmega_outputs(summary: dict, work_dir: str, input_paths: list[str]) -> None:
    """Per-file lambda and PCs from mrmega.log, and the PC-marker counts from mrmega.stdout. Lambdas are matched
    to files by position, so they are only used when there is exactly one per file."""
    log = mrmega.parse_log(_read_text(os.path.join(work_dir, "mrmega.log")))
    lambdas = log["lambdas"] if len(log["lambdas"]) == len(input_paths) else [None] * len(input_paths)
    for entry, path, lam in zip(summary["files"], input_paths, lambdas):
        entry["lambda"], entry["pcs"] = lam, log["pcs"].get(path)
    summary["pc_markers"] = mrmega.parse_stdout(_read_text(os.path.join(work_dir, "mrmega.stdout")))


def _upload_existing(upload, work_dir: str, names) -> None:
    for name in names:
        path = os.path.join(work_dir, name)
        if os.path.exists(path):
            upload(path, name)


def _publish_summary(summary: dict, started: float, work_dir: str, upload) -> None:
    """Stamp the wall time and cost so far, write summary.json and upload it."""
    summary["wall_s"] = round(time.monotonic() - started, 1)
    limits = summary["task_limits"]
    summary["cost_estimate_usd"] = (estimate_cost_usd(limits["vcpu"], limits["memory_gb"], summary["wall_s"])
                                    if limits else None)
    path = os.path.join(work_dir, "summary.json")
    with open(path, "w") as f:
        json.dump(summary, f, indent=2)
    upload(path, "summary.json")


def _error_text(exc: Exception) -> str:
    text = str(exc) or type(exc).__name__
    code = exc.metrics.get("exit_code") if isinstance(exc, mrmega.ToolError) else None
    if isinstance(code, int) and code < 0:
        text += f" (killed by signal {-code} — likely out of memory)"
    return text


def run(manifest: dict, *, fetch, upload, delete, work_dir: str, workers: int = 1) -> dict:
    """Run the manifest end to end and return the final summary; on any failure upload a FAILED summary.json
    (with whichever logs exist) and raise RunFailed.

    fetch(munge_s3_key, local_path) downloads a munged file; upload(local_path, name) and delete(name) act on
    `name` relative to the out-prefix."""
    started = time.monotonic()
    for sub in ("munged", "inputs"):
        os.makedirs(os.path.join(work_dir, sub), exist_ok=True)
    summary = _new_summary(manifest)
    step = _Steps(summary["steps"])

    def path(*parts):
        return os.path.join(work_dir, *parts)

    try:
        with step("validate"):
            opts, files = _validate(manifest, summary)
        names = [_input_name(f) for f in files]
        input_paths = [f"inputs/{name}" for name in names]

        with step("download"):
            for f, name in zip(files, names):
                fetch(f["munge_s3_key"], path("munged", f"{name}.gz"))

        with step("convert"):
            stats = _convert_all([(path("munged", f"{name}.gz"), path(p)) for name, p in zip(names, input_paths)],
                                 opts.input_mode, workers)
            for entry, stat in zip(summary["files"], stats):
                entry.update(rows_in=stat["rows_in"], rows_out=stat["rows_out"], dropped=stat["dropped"])

        with step("mrmega", tool=True) as record:
            with open(path("mrmega.in"), "w") as f:
                f.write("".join(f"{p}\n" for p in input_paths))
            summary["command"] = build_command(opts, mrmega.MRMEGA_BIN, "mrmega.in", "mrmega")
            record.update(mrmega.run_mrmega(summary["command"], work_dir))
        shutil.rmtree(path("inputs"))   # never read again; the biggest files are still to come

        with step("checkpoint"):
            _read_mrmega_outputs(summary, work_dir, input_paths)
            _gzip(path("mrmega.result"), path("mrmega.result.raw.gz"), workers)
            _upload_existing(upload, work_dir, ("mrmega.in", "mrmega.log", "mrmega.stdout", "mrmega.result.raw.gz"))
            os.remove(path("mrmega.result.raw.gz"))     # uploaded; the disk is needed for fixP's output
        _publish_summary(summary, started, work_dir, upload)

        with step("fixp", tool=True) as record:
            record["peak_rss_note"] = _FIXP_PEAK_NOTE
            record.update(mrmega.run_fixp(work_dir))

        with step("summarise"):
            summary["results"] = summarize_results(path("mrmega.result"), path("mrmega.result.fixedP"), opts.pc)
            if summary["results"]["n_analysed"] == 0:
                raise RuntimeError(_NO_MARKERS)

        with step("upload"):
            _gzip(path("mrmega.result.fixedP"), path("mrmega.result.gz"), workers)
            _upload_existing(upload, work_dir, ("mrmega.result.gz", "fixp.stdout"))
        summary["status"] = "SUCCEEDED"
        _publish_summary(summary, started, work_dir, upload)
        delete("mrmega.result.raw.gz")
        return summary
    except Exception as exc:
        summary.update(status="FAILED", failed_step=step.current, error=_error_text(exc))
        try:
            _publish_summary(summary, started, work_dir, upload)
            _upload_existing(upload, work_dir, _LOG_NAMES)
        except Exception as upload_error:   # never mask the original failure
            click.echo(f"could not upload the failed run's outputs: {upload_error}", err=True)
        raise RunFailed(f"step {step.current} failed: {summary['error']}") from exc


@click.command()
@click.option("--manifest", required=True, help="s3://bucket/key of the manifest JSON")
@click.option("--out-prefix", required=True, help="s3://bucket/prefix/ that everything is written under")
@click.option("--local-out", default=None, help="working directory, which must be empty [default: a temporary one]")
@click.option("--workers", type=click.IntRange(min=1), default=min(8, os.cpu_count() or 1), show_default=True,
              help="parallel conversions, and threads for pigz")
def main(manifest, out_prefix, local_out, workers):
    # SIGTERM (Batch timeout, Spot reclaim) becomes an exception so the run is marked FAILED
    # before the follow-up SIGKILL; as PID 1 the worker would otherwise ignore it.
    previous = signal.signal(signal.SIGTERM, _raise_on_sigterm)
    try:
        _main(manifest, out_prefix, local_out, workers)
    finally:
        signal.signal(signal.SIGTERM, previous)


def _main(manifest_uri, out_prefix, local_out, workers):
    try:
        manifest_bucket, manifest_key = parse_s3_uri(manifest_uri)
        out_bucket, out_key = parse_s3_uri(out_prefix)
    except ManifestError as e:
        raise click.UsageError(str(e)) from e
    if not out_key.endswith("/"):
        out_key += "/"
    if local_out is not None:
        os.makedirs(local_out, exist_ok=True)
        if os.listdir(local_out):
            raise click.UsageError(f"--local-out {local_out} is not empty")

    s3 = boto3.client("s3", region_name="us-east-1")
    manifest = json.load(s3.get_object(Bucket=manifest_bucket, Key=manifest_key)["Body"])

    def fetch(key, local_path):
        s3.download_file(manifest["bucket"], key, local_path)

    def upload(local_path, name):
        content_type = _CONTENT_TYPES.get(os.path.splitext(name)[1], "text/plain")
        s3.upload_file(local_path, out_bucket, out_key + name, ExtraArgs={"ContentType": content_type})

    def delete(name):
        s3.delete_object(Bucket=out_bucket, Key=out_key + name)

    work = contextlib.nullcontext(local_out) if local_out else tempfile.TemporaryDirectory(prefix="mrmega_work_")
    with work as work_dir:
        try:
            summary = run(manifest, fetch=fetch, upload=upload, delete=delete, work_dir=work_dir, workers=workers)
        except RunFailed as e:
            raise click.ClickException(str(e)) from e
    click.echo(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
