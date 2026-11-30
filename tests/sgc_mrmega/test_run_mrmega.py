import gzip
import io
import json
import os
import re
import shutil
import signal
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace

import pytest
from click.testing import CliRunner

from sgc_mrmega import mrmega, run_mrmega
from sgc_mrmega.manifest import build_manifest
from sgc_mrmega.options import build_command, parse_options
from sgc_mrmega.run_mrmega import RunFailed, _gzip, _raise_on_sigterm, run
from sgc_mrmega.summarize import estimate_cost_usd
from tests.sgc_metal.fixtures import write_munged

# Fake MR-MEGA: FAKE_MRMEGA picks the behaviour (ok, fail, kill, small, sigterm). Reads every input (mrmega.digests
# records what it saw), writes mrmega.result (pc=3, 10 markers in 6 cohorts) and mrmega.log with a Lambda line per
# input and a PCs block for every input. "sigterm" sends SIGTERM to its parent, as Batch does to the worker.
FAKE_MRMEGA = """
import hashlib, os, signal, sys, time
if "--version" in sys.argv:
    print("fake-mrmega 0.2")
    sys.exit(0)
mode = os.environ.get("FAKE_MRMEGA", "ok")
args = sys.argv[1:]
infile, out = args[args.index("-i") + 1], args[args.index("-o") + 1]
paths = open(infile).read().split()
with open("mrmega.digests", "w") as f:
    for path in paths:
        f.write(f"{path} {hashlib.sha256(open(path, 'rb').read()).hexdigest()}\\n")
print("Altogether 10 good markers.")
print("Selected 8 independent variants for EAF correlation calculation", flush=True)
if mode == "fail":
    print("boom")
    sys.exit(1)
if mode == "kill":
    os.kill(os.getpid(), 9)
if mode == "sigterm":
    os.kill(os.getppid(), signal.SIGTERM)
    time.sleep(30)
header = ["MarkerName", "Chromosome", "Position", "EA", "NEA", "EAF", "Nsample", "Ncohort", "Effects"]
header += [f"{kind}_{i}" for i in range(4) for kind in ("beta", "se")]
header += [f"{col}_{name}" for name in ("association", "ancestry_het", "residual_het")
           for col in ("chisq", "ndf", "P-value")]
header += ["lnBF", "Comments"]
with open(out + ".result", "w") as f:
    f.write("\\t".join(header) + "\\n")
    for m in range(10):
        row = {name: "1" for name in header}
        row.update({"MarkerName": f"1:{100 + m}:A:G", "Ncohort": "6", "Comments": "NA"})
        row["P-value_association"] = "1e-09" if m == 0 else "0.5"
        if mode == "small":
            row["Comments"] = "SmallCohortCount"
        f.write("\\t".join(row[name] for name in header) + "\\n")
with open(out + ".log", "w") as f:
    for i, _ in enumerate(paths):
        f.write(f"Lambda:{1 + i / 100}\\n")
    f.write("Principal components:\\nPCs PC0 PC1 PC2 PC3\\n")
    for i, path in enumerate(paths):
        f.write(f"{path} {i} {i + 0.25} {i + 0.5} {i + 0.75}\\n")
    f.write("\\n")
"""

# Fake Rscript: copies input= to out=, spelling the P-value_ headers the way R's read.table does. It refuses to run
# while inputs/ or the local raw checkpoint are still on disk. FAKE_RSCRIPT is fail or sigterm (as for the fake above).
FAKE_RSCRIPT = """
import os, signal, sys, time
if "--version" in sys.argv:
    print("fake-rscript 4.4")
    sys.exit(0)
if os.path.exists("inputs") or os.path.exists("mrmega.result.raw.gz"):
    print("disk was not freed before fixP")
    sys.exit(3)
mode = os.environ.get("FAKE_RSCRIPT")
if mode == "fail":
    print("R boom")
    sys.exit(1)
if mode == "sigterm":
    os.kill(os.getppid(), signal.SIGTERM)
    time.sleep(30)
args = dict(a.split("=", 1) for a in sys.argv[1:] if "=" in a)
with open(args["input"]) as src, open(args["out"], "w") as dst:
    dst.write(src.readline().replace("P-value_", "P.value_"))
    dst.write(src.read())
"""

MUNGED_ROW = {"SNP_ID": "1:100:A:G", "Chromosome": "1", "Position": "100", "Effect_allele": "G",
              "Non-effect_allele": "A", "Beta": "0.1", "SE": "0.05", "Effect_AF": "0.3", "Imp_Quality": "0.95",
              "N_CAS": "100", "N_CON": "200"}
BUCKET = "reg-bucket"


def _tool(path, body):
    path.write_text("#!/usr/bin/env python3\n" + body)
    path.chmod(0o755)
    return str(path)


@pytest.fixture(autouse=True)
def _hermetic(tmp_path, monkeypatch):
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    monkeypatch.setattr(mrmega, "MRMEGA_BIN", _tool(bin_dir / "fake-mrmega", FAKE_MRMEGA))
    monkeypatch.setattr(mrmega, "RSCRIPT_BIN", _tool(bin_dir / "fake-rscript", FAKE_RSCRIPT))
    monkeypatch.setattr(run_mrmega, "GIT_SHA_FILE", str(tmp_path / "no_git_sha.txt"))
    monkeypatch.setattr(run_mrmega, "task_limits", lambda: None)  # never reach for an ECS endpoint


def _file(i):
    return {"file_id": f"f{i}", "dataset": "UK Biobank" if i == 0 else f"DS{i}", "cohort": f"cohort{i}",
            "ancestry": "EUR" if i < 3 else "EAS", "cases": None if i == 5 else 100 + i, "controls": 1000 + i,
            "munge_s3_key": f"munge/f{i}/standardised.tsv.gz", "munge_maf_min": 0.01, "munge_info_min": 0.4,
            "munge_n_out": 5000 + i}


def _env(base, n_files=6, **manifest_overrides):
    """Munged inputs under a fake bucket dir, a manifest for them, and fetch/upload/delete acting on local dirs.
    File i has 3 + i good rows and one row with an unusable EAF."""
    base.mkdir(parents=True, exist_ok=True)
    s3 = base / "s3"
    files = [_file(i) for i in range(n_files)]
    for i, f in enumerate(files):
        path = s3 / BUCKET / f["munge_s3_key"]
        path.parent.mkdir(parents=True, exist_ok=True)
        rows = [{**MUNGED_ROW, "SNP_ID": f"1:{100 + r}:A:G", "Position": str(100 + r)} for r in range(3 + i)]
        write_munged(str(path), rows + [{**MUNGED_ROW, "Effect_AF": "NA"}])
    manifest = build_manifest(**{
        "test_id": "PSOR-20261201T090507-a1b2", "phenotype": "PSOR", "bucket": BUCKET, "source_db": "qa",
        "created_by": "dhite", "git_sha": "abc1234", "created_at": datetime(2026, 12, 1, 9, 5, 7),
        "options": parse_options({}), "files": files, "skipped": [], **manifest_overrides})
    out = base / "out"
    out.mkdir()
    env = SimpleNamespace(manifest=manifest, out=out, s3=s3, work=str(base / "work"), fetch_calls=[],
                          uploads=[], summaries=[], deleted=[])

    def fetch(key, local_path):
        env.fetch_calls.append(key)
        shutil.copy(s3 / BUCKET / key, local_path)

    def upload(local_path, name):
        env.uploads.append(name)
        shutil.copy(local_path, out / name)
        if name == "summary.json":
            env.summaries.append(json.loads(Path(local_path).read_text()))

    def delete(name):
        env.deleted.append(name)
        (out / name).unlink()

    env.kwargs = {"fetch": fetch, "upload": upload, "delete": delete, "work_dir": env.work}
    return env


def _summary(env):
    return json.loads((env.out / "summary.json").read_text())


def _failed_run(env, **kwargs):
    with pytest.raises(RunFailed):
        run(env.manifest, **env.kwargs, **kwargs)
    return _summary(env)


def test_success_writes_final_outputs(tmp_path):
    env = _env(tmp_path)
    s = run(env.manifest, **env.kwargs)
    out = env.out
    assert sorted(os.listdir(out)) == ["fixp.stdout", "mrmega.in", "mrmega.log", "mrmega.result.gz",
                                       "mrmega.stdout", "summary.json"]
    assert s == _summary(env)
    assert s["status"] == "SUCCEEDED" and s["n_files"] == 6 and s["results"]["n_analysed"] == 10
    assert s["error"] is None and s["failed_step"] is None
    assert set(s["steps"]) == {"validate", "download", "convert", "mrmega", "checkpoint", "fixp", "summarise", "upload"}
    assert all("elapsed_s" in step for step in s["steps"].values())
    assert all("rows_out" in f and "pcs" in f for f in s["files"])

    assert (s["test_id"], s["phenotype"], s["git_sha_manifest"], s["git_sha_image"]) == (
        "PSOR-20261201T090507-a1b2", "PSOR", "abc1234", None)
    assert s["versions"] == {"mrmega": "fake-mrmega 0.2", "r": "fake-rscript 4.4"}
    assert s["options"] == env.manifest["options"]
    assert s["command"] == build_command(parse_options({}), mrmega.MRMEGA_BIN, "mrmega.in", "mrmega")
    assert (s["total_cases"], s["total_controls"]) == (100 + 101 + 102 + 103 + 104, sum(1000 + i for i in range(6)))
    assert s["pc_markers"] == {"n_good_pc_markers": 10, "n_selected_pc_markers": 8}
    assert s["results"]["n_genome_wide_sig"] == 1 and s["results"]["ncohort_hist"][">=6"] == 10
    assert s["task_limits"] is None and s["cost_estimate_usd"] is None and s["wall_s"] >= 0

    assert s["steps"]["mrmega"]["exit_code"] == 0 and s["steps"]["mrmega"]["peak_rss_mb"] > 0
    assert s["steps"]["fixp"]["exit_code"] == 0
    assert s["steps"]["fixp"]["peak_rss_note"] == ("RUSAGE_CHILDREN max over all children so far; "
                                                   "equals MR-MEGA's peak when R peaked lower")

    names = [f"inputs/{'EUR' if i < 3 else 'EAS'}_{'UK_Biobank' if i == 0 else f'DS{i}'}_f{i}.tsv" for i in range(6)]
    assert (out / "mrmega.in").read_text().splitlines() == names
    for i, f in enumerate(s["files"]):
        assert f["file_id"] == f"f{i}" and f["ancestry"] == ("EUR" if i < 3 else "EAS")
        assert (f["rows_in"], f["rows_out"], f["dropped"]["bad_eaf"]) == (4 + i, 3 + i, 1)
        assert f["lambda"] == 1 + i / 100 and f["pcs"] == [i, i + 0.25, i + 0.5, i + 0.75]
    assert [line.split()[0] for line in Path(env.work, "mrmega.digests").read_text().splitlines()] == names
    assert os.listdir(os.path.join(env.work, "munged")) == []   # each munged file goes once converted
    assert not os.path.exists(os.path.join(env.work, "inputs"))                  # freed once MR-MEGA exited 0
    assert not os.path.exists(os.path.join(env.work, "mrmega.result.raw.gz"))    # freed once uploaded

    with gzip.open(out / "mrmega.result.gz", "rt") as fh:
        header = fh.readline()
        assert "P.value_association" in header and "P-value_association" not in header
        assert len(fh.readlines()) == 10
    assert env.deleted == ["mrmega.result.raw.gz"]


STEPS = ("validate", "download", "convert", "mrmega", "checkpoint", "fixp", "summarise", "upload")


def _progress(capsys):
    return [line for line in capsys.readouterr().out.splitlines() if line.startswith("[mrmega] ")]


def test_every_step_prints_a_start_and_an_end_line(tmp_path, capsys):
    env = _env(tmp_path)
    run(env.manifest, **env.kwargs)
    lines = _progress(capsys)
    assert len(lines) == 2 * len(STEPS)
    for i, name in enumerate(STEPS):
        assert lines[2 * i] == f"[mrmega] start {name}"
        end = lines[2 * i + 1]
        assert re.fullmatch(rf"\[mrmega\] done {name} \d+\.\d+s peak_rss_mb=\d+\.\d+", end), end


def test_the_end_line_of_a_failed_step_names_the_step_and_error_type(tmp_path, monkeypatch, capsys):
    monkeypatch.setenv("FAKE_MRMEGA", "fail")
    _failed_run(_env(tmp_path))
    lines = _progress(capsys)
    assert lines[-2] == "[mrmega] start mrmega"
    assert re.fullmatch(r"\[mrmega\] failed mrmega ToolError \d+\.\d+s peak_rss_mb=\d+\.\d+", lines[-1]), lines[-1]
    assert "[mrmega] start checkpoint" not in lines     # nothing ran past the failure


def test_a_step_that_fails_before_any_tool_still_gets_an_end_line(tmp_path, capsys):
    env = _env(tmp_path)
    env.kwargs["fetch"] = lambda key, local_path: (_ for _ in ()).throw(OSError("no network"))
    _failed_run(env)
    assert _progress(capsys)[-1].startswith("[mrmega] failed download OSError ")


def test_checkpoint_is_uploaded_before_fixp_and_marked_running(tmp_path):
    env = _env(tmp_path)
    run(env.manifest, **env.kwargs)
    checkpoint = env.uploads[:env.uploads.index("summary.json") + 1]
    assert sorted(checkpoint) == ["mrmega.in", "mrmega.log", "mrmega.result.raw.gz", "mrmega.stdout", "summary.json"]
    first, last = env.summaries[0], env.summaries[-1]
    assert first["status"] == "RUNNING" and last["status"] == "SUCCEEDED"
    assert first["files"][2]["pcs"] == [2, 2.25, 2.5, 2.75] and first["pc_markers"]["n_selected_pc_markers"] == 8
    assert "fixp" not in first["steps"] and first["results"] is None


def test_parallel_conversion_matches_inline(tmp_path):
    inline, parallel = _env(tmp_path / "inline"), _env(tmp_path / "parallel")
    a = run(inline.manifest, **inline.kwargs, workers=1)
    b = run(parallel.manifest, **parallel.kwargs, workers=2)
    assert (inline.out / "mrmega.in").read_text() == (parallel.out / "mrmega.in").read_text()
    assert [f["rows_out"] for f in a["files"]] == [f["rows_out"] for f in b["files"]] == [3, 4, 5, 6, 7, 8]
    assert [f["dropped"] for f in a["files"]] == [f["dropped"] for f in b["files"]]
    digests = Path(inline.work, "mrmega.digests").read_text()    # what MR-MEGA read from each converted input
    assert digests == Path(parallel.work, "mrmega.digests").read_text() and len(digests.splitlines()) == 6
    with gzip.open(parallel.out / "mrmega.result.gz", "rt") as fh:
        assert len(fh.readlines()) == 11


def test_mrmega_failure_records_failed_summary(tmp_path, monkeypatch):
    monkeypatch.setenv("FAKE_MRMEGA", "fail")
    env = _env(tmp_path)
    s = _failed_run(env)
    assert s["status"] == "FAILED" and s["failed_step"] == "mrmega" and "boom" in s["error"]
    assert "mrmega.result.gz" not in os.listdir(env.out) and "mrmega.result.raw.gz" not in os.listdir(env.out)
    assert {"mrmega.in", "mrmega.stdout", "summary.json"} <= set(os.listdir(env.out))
    assert s["steps"]["mrmega"]["exit_code"] == 1 and s["steps"]["mrmega"]["elapsed_s"] >= 0
    assert "checkpoint" not in s["steps"] and "(killed by signal" not in s["error"]
    assert [f["rows_out"] for f in s["files"]] == [3, 4, 5, 6, 7, 8]    # the conversion work is still reported


def test_run_failed_message_names_the_step(tmp_path, monkeypatch):
    monkeypatch.setenv("FAKE_MRMEGA", "fail")
    env = _env(tmp_path)
    with pytest.raises(RunFailed, match=r"(?s)step mrmega failed.*boom"):
        run(env.manifest, **env.kwargs)


def test_mrmega_killed_by_signal_says_likely_out_of_memory(tmp_path, monkeypatch):
    monkeypatch.setenv("FAKE_MRMEGA", "kill")
    env = _env(tmp_path)
    s = _failed_run(env)
    assert s["failed_step"] == "mrmega"
    assert s["error"].endswith(" (killed by signal 9 — likely out of memory)")
    assert s["steps"]["mrmega"]["exit_code"] == -9
    assert "mrmega.result.raw.gz" not in os.listdir(env.out)


def test_fixp_failure_keeps_checkpoint(tmp_path, monkeypatch):
    monkeypatch.setenv("FAKE_RSCRIPT", "fail")
    env = _env(tmp_path)
    s = _failed_run(env)
    assert s["status"] == "FAILED" and s["failed_step"] == "fixp" and "R boom" in s["error"]
    assert "mrmega.result.raw.gz" in os.listdir(env.out)
    assert {"mrmega.in", "mrmega.log", "mrmega.stdout", "fixp.stdout", "summary.json"} <= set(os.listdir(env.out))
    assert "mrmega.result.gz" not in os.listdir(env.out) and env.deleted == []
    assert not os.path.exists(os.path.join(env.work, "inputs"))
    # MR-MEGA's measurements survive R's failure
    assert s["steps"]["mrmega"]["exit_code"] == 0 and s["steps"]["mrmega"]["peak_rss_mb"] > 0
    assert s["steps"]["fixp"]["exit_code"] == 1 and "peak_rss_note" in s["steps"]["fixp"]
    assert s["files"][1]["pcs"] == [1, 1.25, 1.5, 1.75] and s["pc_markers"]["n_good_pc_markers"] == 10


@pytest.fixture
def worker_sigterm_handler():
    """main()'s SIGTERM handler, installed around run() and restored after, so a real SIGTERM can't kill pytest."""
    previous = signal.signal(signal.SIGTERM, _raise_on_sigterm)
    yield
    signal.signal(signal.SIGTERM, previous)


def test_sigterm_during_mrmega_keeps_its_peak_rss(tmp_path, monkeypatch, worker_sigterm_handler):
    monkeypatch.setenv("FAKE_MRMEGA", "sigterm")
    env = _env(tmp_path)
    s = _failed_run(env)
    assert s["status"] == "FAILED" and s["failed_step"] == "mrmega" and "SIGTERM" in s["error"]
    assert s["steps"]["mrmega"]["peak_rss_mb"] > 0      # no ToolError, so no metrics: read from RUSAGE_CHILDREN
    assert "exit_code" not in s["steps"]["mrmega"] and s["steps"]["mrmega"]["elapsed_s"] >= 0
    assert {"mrmega.in", "mrmega.stdout", "summary.json"} <= set(os.listdir(env.out))


def test_sigterm_during_fixp_keeps_its_peak_rss_and_the_checkpoint(tmp_path, monkeypatch, worker_sigterm_handler):
    monkeypatch.setenv("FAKE_RSCRIPT", "sigterm")
    env = _env(tmp_path)
    s = _failed_run(env)
    assert s["failed_step"] == "fixp" and "SIGTERM" in s["error"]
    assert s["steps"]["fixp"]["peak_rss_mb"] > 0 and "peak_rss_note" in s["steps"]["fixp"]
    assert "mrmega.result.raw.gz" in os.listdir(env.out)


def test_steps_that_run_no_tool_get_no_peak_rss(tmp_path):
    env = _env(tmp_path)
    env.kwargs["fetch"] = lambda key, local_path: (_ for _ in ()).throw(RuntimeError("no network"))
    s = _failed_run(env)
    assert s["failed_step"] == "download" and "peak_rss_mb" not in s["steps"]["download"]


def test_fixp_killed_by_signal_says_likely_out_of_memory(tmp_path, monkeypatch):
    kill = _tool(tmp_path / "kill-rscript", "import os\nos.kill(os.getpid(), 9)\n")
    monkeypatch.setattr(mrmega, "RSCRIPT_BIN", kill)
    env = _env(tmp_path)
    s = _failed_run(env)
    assert s["failed_step"] == "fixp" and "(killed by signal 9 — likely out of memory)" in s["error"]
    assert "mrmega.result.raw.gz" in os.listdir(env.out)


def test_zero_analysed_fails(tmp_path, monkeypatch):    # Review Focus 3
    monkeypatch.setenv("FAKE_MRMEGA", "small")
    env = _env(tmp_path)
    s = _failed_run(env)
    assert s["failed_step"] == "summarise" and "no markers analysed" in s["error"]
    assert "mrmega.result.raw.gz" in os.listdir(env.out) and "mrmega.result.gz" not in os.listdir(env.out)
    assert s["results"]["comments"] == {"SmallCohortCount": 10}     # what was found is kept


def test_invalid_manifest_fails_before_download(tmp_path):
    env = _env(tmp_path)
    env.manifest["files"] = env.manifest["files"][:5]   # below min_files
    s = _failed_run(env)
    assert s["failed_step"] == "validate" and "at least 6 files" in s["error"] and env.fetch_calls == []
    assert s["status"] == "FAILED" and s["test_id"] == "PSOR-20261201T090507-a1b2" and s["n_files"] is None


@pytest.mark.parametrize("key, value", [("bucket", ""), ("bucket", None), ("test_id", ""), ("test_id", 7)])
def test_bucket_and_test_id_must_be_non_empty_strings(tmp_path, key, value):
    env = _env(tmp_path)
    env.manifest[key] = value
    s = _failed_run(env)
    assert s["failed_step"] == "validate" and key in s["error"] and env.fetch_calls == []


def test_manifest_that_is_not_an_object_fails_at_validate(tmp_path):
    env = _env(tmp_path)
    env.manifest = ["not", "a", "manifest"]
    s = _failed_run(env)
    assert s["failed_step"] == "validate" and s["test_id"] is None and env.fetch_calls == []


def test_download_failure_records_failed_summary(tmp_path):
    env = _env(tmp_path)
    real_fetch = env.kwargs["fetch"]

    def flaky_fetch(key, local_path):
        if key.endswith("f2/standardised.tsv.gz"):
            raise RuntimeError("terminated by SIGTERM (Batch timeout or Spot reclaim)")
        real_fetch(key, local_path)

    env.kwargs["fetch"] = flaky_fetch
    s = _failed_run(env)
    assert s["failed_step"] == "download" and "SIGTERM" in s["error"]
    assert s["steps"]["download"]["elapsed_s"] >= 0 and "convert" not in s["steps"]
    assert len(env.fetch_calls) == 2 and "mrmega.in" not in os.listdir(env.out)


@pytest.mark.parametrize("workers", [1, 2])
def test_unreadable_munged_file_fails_at_convert(tmp_path, workers):
    env = _env(tmp_path)
    with gzip.open(env.s3 / BUCKET / "munge/f3/standardised.tsv.gz", "wt") as fh:
        fh.write("SNP_ID\tBeta\n")
    s = _failed_run(env, workers=workers)
    assert s["failed_step"] == "convert" and "missing required column" in s["error"]
    assert "mrmega" not in s["steps"]


def test_cost_estimate_uses_the_task_limits(tmp_path, monkeypatch):
    monkeypatch.setattr(run_mrmega, "task_limits", lambda: {"vcpu": 16.0, "memory_gb": 120.0})
    env = _env(tmp_path)
    s = run(env.manifest, **env.kwargs)
    assert s["task_limits"] == {"vcpu": 16.0, "memory_gb": 120.0}
    assert s["cost_estimate_usd"] == estimate_cost_usd(16.0, 120.0, s["wall_s"])


def test_git_sha_of_the_image_is_recorded(tmp_path, monkeypatch):
    sha_file = tmp_path / "git_sha.txt"
    sha_file.write_text("deadbeef\n")
    monkeypatch.setattr(run_mrmega, "GIT_SHA_FILE", str(sha_file))
    env = _env(tmp_path)
    assert run(env.manifest, **env.kwargs)["git_sha_image"] == "deadbeef"


def test_sigterm_handler_raises():
    with pytest.raises(RuntimeError, match="SIGTERM"):
        _raise_on_sigterm(15, None)


@pytest.mark.parametrize("with_pigz", [True, False])
def test_gzip_output_reads_with_python_gzip(tmp_path, monkeypatch, with_pigz):
    if with_pigz and not shutil.which("pigz"):
        pytest.skip("pigz is not installed")
    if not with_pigz:
        monkeypatch.setattr(run_mrmega.shutil, "which", lambda name: None)
    data = b"MarkerName\tP-value\n" + b"1:100:A:G\t0.5\n" * 5000
    (tmp_path / "plain").write_bytes(data)
    _gzip(str(tmp_path / "plain"), str(tmp_path / "plain.gz"), 2)
    with gzip.open(tmp_path / "plain.gz", "rb") as fh:
        assert fh.read() == data


class _FakeS3:
    """boto3's S3 client as a directory tree: <root>/<bucket>/<key>."""

    def __init__(self, root):
        self.root, self.content_types = Path(root), {}

    def get_object(self, Bucket, Key):
        return {"Body": io.BytesIO((self.root / Bucket / Key).read_bytes())}

    def download_file(self, bucket, key, path):
        shutil.copy(self.root / bucket / key, path)

    def upload_file(self, path, bucket, key, ExtraArgs=None):
        target = self.root / bucket / key
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy(path, target)
        self.content_types[key] = (ExtraArgs or {}).get("ContentType")

    def delete_object(self, Bucket, Key):
        (self.root / Bucket / Key).unlink()


def _invoke(tmp_path, monkeypatch, *extra, out_prefix="s3://reg-bucket/sgc/mrmega-test/T1/"):
    env = _env(tmp_path)
    s3 = _FakeS3(env.s3)
    (env.s3 / BUCKET / "sgc/mrmega-test/T1").mkdir(parents=True)
    (env.s3 / BUCKET / "sgc/mrmega-test/T1/manifest.json").write_text(json.dumps(env.manifest))
    monkeypatch.setattr(run_mrmega.boto3, "client", lambda *a, **k: s3)
    result = CliRunner().invoke(run_mrmega.main, [
        "--manifest", "s3://reg-bucket/sgc/mrmega-test/T1/manifest.json", "--out-prefix", out_prefix,
        "--local-out", str(tmp_path / "local_out"), "--workers", "2", *extra])
    return result, s3, env.s3 / BUCKET / "sgc/mrmega-test/T1"


@pytest.mark.parametrize("out_prefix", ["s3://reg-bucket/sgc/mrmega-test/T1/", "s3://reg-bucket/sgc/mrmega-test/T1"])
def test_main_reads_manifest_from_s3_and_uploads_under_the_prefix(tmp_path, monkeypatch, out_prefix):
    before = signal.getsignal(signal.SIGTERM)
    result, s3, prefix = _invoke(tmp_path, monkeypatch, out_prefix=out_prefix)
    assert result.exit_code == 0, result.output
    assert sorted(p.name for p in prefix.iterdir()) == ["fixp.stdout", "manifest.json", "mrmega.in", "mrmega.log",
                                                        "mrmega.result.gz", "mrmega.stdout", "summary.json"]
    assert json.loads((prefix / "summary.json").read_text())["status"] == "SUCCEEDED"
    types = {key.rsplit("/", 1)[1]: ctype for key, ctype in s3.content_types.items()}
    assert types["summary.json"] == "application/json" and types["mrmega.result.gz"] == "application/gzip"
    assert types["mrmega.result.raw.gz"] == "application/gzip" and types["mrmega.in"] == "text/plain"
    assert types["mrmega.log"] == types["mrmega.stdout"] == types["fixp.stdout"] == "text/plain"
    assert '"status": "SUCCEEDED"' in result.output
    assert signal.getsignal(signal.SIGTERM) is before
    assert (tmp_path / "local_out" / "mrmega.in").exists()      # --local-out is the working dir


def test_main_exits_1_after_uploading_the_failed_summary(tmp_path, monkeypatch):
    monkeypatch.setenv("FAKE_MRMEGA", "fail")
    before = signal.getsignal(signal.SIGTERM)
    result, _, prefix = _invoke(tmp_path, monkeypatch)
    assert result.exit_code == 1 and "boom" in result.output
    s = json.loads((prefix / "summary.json").read_text())
    assert s["status"] == "FAILED" and s["failed_step"] == "mrmega"
    assert signal.getsignal(signal.SIGTERM) is before


def test_main_refuses_a_local_out_that_is_not_empty(tmp_path, monkeypatch):
    (tmp_path / "local_out").mkdir()
    (tmp_path / "local_out" / "stale").write_text("x")
    result, _, prefix = _invoke(tmp_path, monkeypatch)
    assert result.exit_code != 0 and "not empty" in result.output
    assert not (prefix / "summary.json").exists()


def test_main_rejects_a_bad_out_prefix(tmp_path, monkeypatch):
    result, _, _ = _invoke(tmp_path, monkeypatch, out_prefix="not-an-s3-uri")
    assert result.exit_code != 0 and "s3://" in result.output
