"""Runs MR-MEGA and the authors' fixP.r (timed, peak memory recorded) and parses MR-MEGA's log and stdout.

Stdlib only: the Batch worker image has nothing but boto3 and click."""
import collections
import os
import re
import resource
import subprocess
import time
from pathlib import Path

MRMEGA_BIN = os.environ.get("MRMEGA_BIN", "MR-MEGA")
RSCRIPT_BIN = os.environ.get("RSCRIPT_BIN", "Rscript")
FIXP_SCRIPT = os.environ.get("FIXP_SCRIPT", str(Path(__file__).with_name("fixP.r")))

_TAIL_LINES = 40
_VERSION_TIMEOUT_S = 30
_GOOD_MARKERS = re.compile(r"Altogether\s+(\d+)\s+good markers")
_SELECTED_MARKERS = re.compile(r"Selected\s+(\d+)\s+independent variants")


class ToolError(RuntimeError):
    """A tool could not run or did not produce its output; metrics is whatever run_tool recorded."""

    def __init__(self, message: str, metrics: dict | None = None):
        super().__init__(message)
        self.metrics = metrics or {}


def run_tool(cmd: list[str], cwd: str, output_path: str) -> dict:
    """Run cmd in cwd with stdout and stderr sent to output_path. A non-zero exit is reported in the
    returned metrics, not raised; only a failure to start the process (OSError, e.g. a missing binary) raises
    ToolError. peak_rss_mb is RUSAGE_CHILDREN's ru_maxrss after the child exits: the peak over every child
    this process has waited for so far, so a later tool reports max(earlier tools, itself)."""
    start = time.monotonic()
    try:
        with open(output_path, "wb") as out:
            exit_code = subprocess.run(cmd, cwd=cwd, stdout=out, stderr=subprocess.STDOUT).returncode
    except OSError as e:
        raise ToolError(f"could not run {cmd[0]}: {e}",
                        {"cmd": cmd, "exit_code": None, "elapsed_s": round(time.monotonic() - start, 1),
                         "peak_rss_mb": None}) from e
    elapsed = time.monotonic() - start
    rss_kib = resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss  # KiB on Linux
    return {"cmd": cmd, "exit_code": exit_code, "elapsed_s": round(elapsed, 1), "peak_rss_mb": round(rss_kib / 1024, 1)}


def _tail(path: str) -> str:
    with open(path, errors="replace") as f:
        return "".join(collections.deque(f, maxlen=_TAIL_LINES)).rstrip("\n")


def _run_checked(name: str, cmd: list[str], work_dir: str, stdout_name: str, expected_output: str) -> dict:
    """run_tool in work_dir; ToolError (with the tail of its output) unless it exited 0 and wrote expected_output."""
    stdout_path = os.path.join(work_dir, stdout_name)
    metrics = run_tool(cmd, work_dir, stdout_path)
    if metrics["exit_code"] != 0 or not os.path.exists(os.path.join(work_dir, expected_output)):
        raise ToolError(f"{name} exited {metrics['exit_code']}: {_tail(stdout_path)}", metrics)
    return metrics


def run_mrmega(cmd: list[str], work_dir: str) -> dict:
    """Run the MR-MEGA command in work_dir (output in mrmega.stdout); it must leave mrmega.result there."""
    return _run_checked("MR-MEGA", cmd, work_dir, "mrmega.stdout", "mrmega.result")


def run_fixp(work_dir: str) -> dict:
    """Recompute the three P-value columns of work_dir/mrmega.result with fixP.r, into mrmega.result.fixedP."""
    cmd = [RSCRIPT_BIN, FIXP_SCRIPT, "input=mrmega.result", "out=mrmega.result.fixedP"]
    return _run_checked("fixP.r", cmd, work_dir, "fixp.stdout", "mrmega.result.fixedP")


def parse_log(text: str) -> dict:
    """MR-MEGA's <out>.log: a `Lambda:<x>` line per input in input order, an optional `GCO Lambda:<x>`, and
    the `Principal components:` block (a `PCs PC0 PC1 ...` header, then `<path> v0 v1 ...` per input, ended by
    a blank line)."""
    pcs, lambdas, gco_lambda = {}, [], None
    lines = iter(text.splitlines())
    for line in lines:
        if line.startswith("Lambda:"):
            lambdas.append(float(line[len("Lambda:"):]))
        elif line.startswith("GCO Lambda:"):
            gco_lambda = float(line[len("GCO Lambda:"):])
        elif line.strip() == "Principal components:":
            next(lines, None)  # the PCs PC0 PC1 ... header
            for row in lines:
                if not row.strip():
                    break
                path, *values = row.split()
                pcs[path] = [float(v) for v in values]
    return {"pcs": pcs, "lambdas": lambdas, "gco_lambda": gco_lambda}


def parse_stdout(text: str) -> dict:
    """The marker counts MR-MEGA prints, or None for a line it did not print."""
    good, selected = _GOOD_MARKERS.search(text), _SELECTED_MARKERS.search(text)
    return {"n_good_pc_markers": int(good.group(1)) if good else None,
            "n_selected_pc_markers": int(selected.group(1)) if selected else None}


def _first_line(cmd: list[str]) -> str | None:
    try:
        proc = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, errors="replace",
                              timeout=_VERSION_TIMEOUT_S)
    except (OSError, subprocess.SubprocessError):
        return None
    return next((line.strip() for line in proc.stdout.splitlines() if line.strip()), None)


def tool_versions() -> dict:
    """The first non-empty line of each tool's --version (stdout and stderr), None where it can't be had."""
    return {"mrmega": _first_line([MRMEGA_BIN, "--version"]), "r": _first_line([RSCRIPT_BIN, "--version"])}
