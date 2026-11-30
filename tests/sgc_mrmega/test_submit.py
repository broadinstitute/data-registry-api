import json
import os
import re
import subprocess
from unittest.mock import MagicMock

import click
import pytest
from click.testing import CliRunner

from sgc_mrmega import submit_mrmega_test as sub
from sgc_mrmega.manifest import validate_manifest
from sgc_mrmega.submit_mrmega_test import (QA_BUCKET, QA_DB, check_target, git_sha, main, memory_estimate_gb,
                                           restrict, submit)
from tests.sgc_mrmega.test_select import _row


def _rows(n, **overrides):
    return [_row(i, **overrides) for i in range(1, n + 1)]


@pytest.fixture
def env(monkeypatch):
    """Patch the three outside seams (DB engine, row fetch, AWS clients); the fakes record every call."""
    monkeypatch.delenv("DATA_REGISTRY_DB_CONNECTION", raising=False)
    state = MagicMock()
    state.rows = _rows(6)
    state.s3, state.batch = MagicMock(), MagicMock()
    state.batch.submit_job.return_value = {"jobId": "job-123"}
    state.fetch = MagicMock(side_effect=lambda engine, phenotype: state.rows)
    monkeypatch.setattr(sub, "_engine", lambda db_name: f"engine:{db_name}")
    monkeypatch.setattr(sub, "fetch_rows", state.fetch)
    monkeypatch.setattr(sub, "_clients", lambda: (state.s3, state.batch))
    monkeypatch.setattr(sub, "git_sha", lambda: "abc123")

    def run(*args, phenotype="BMI"):
        base = ["--phenotype", phenotype, "--db-name", QA_DB, "--bucket", QA_BUCKET]
        return CliRunner().invoke(main, [*base, *args])
    state.run = run
    return state


def _assert_no_aws_calls(env):
    env.s3.put_object.assert_not_called()
    env.batch.submit_job.assert_not_called()


def test_refuses_non_qa_targets(env):
    result = CliRunner().invoke(main, ["--phenotype", "BMI", "--db-name", "dataregistry", "--bucket", QA_BUCKET])
    assert result.exit_code != 0 and "QA" in result.output
    result = CliRunner().invoke(main, ["--phenotype", "BMI", "--db-name", QA_DB, "--bucket", "dig-data-registry"])
    assert result.exit_code != 0 and "QA" in result.output
    env.fetch.assert_not_called()
    _assert_no_aws_calls(env)


def test_check_target():
    check_target(QA_DB, QA_BUCKET)
    for db_name, bucket in (("dataregistry", QA_BUCKET), (QA_DB, "dig-data-registry"), ("", "")):
        with pytest.raises(click.UsageError, match="QA"):
            check_target(db_name, bucket)


def test_dry_run_submits_nothing(env):
    result = env.run("--dry-run")
    assert result.exit_code == 0, result.output
    assert "--pc 3 --qt" in result.output
    assert re.search(r"BMI-\d{8}T\d{6}-[0-9a-f]{4}", result.output)
    env.fetch.assert_called_once_with(f"engine:{QA_DB}", "BMI")
    _assert_no_aws_calls(env)


def test_output_shows_the_selection_and_the_estimate(env):
    env.rows = [_row(1, ancestry="EUR", munge_n_out=10_000_000), _row(2, ancestry="EUR", munge_n_out=20_000_000),
                _row(3, ancestry="AFR"), _row(4, ancestry="AFR"), _row(5, ancestry="AFR"), _row(6, ancestry="AFR"),
                _row(7, genome_build="GRCh37")]
    result = env.run("--dry-run")
    out = result.output
    assert result.exit_code == 0, out
    assert "EUR: 2 files" in out and "AFR: 4 files" in out
    assert "DS1" in out and "cases=10" in out and "controls=20" in out and "munge_n_out=10000000" in out
    # each selected file's line starts with its id: that is what the operator picks --file-id values from
    for n in range(1, 7):
        assert re.search(rf"^ +f{n} +DS{n} +cases=10 controls=20 munge_n_out=", out, re.M), out
    assert "f7" in out and "genome build 'GRCh37' is not GRCh38" in out    # skipped, with the reason
    assert "MR-MEGA -i mrmega.in -o mrmega --pc 3 --qt" in out
    assert '"min_files": 6' in out
    assert "distinct-marker count is only known after the run" in out
    assert "16 vCPU" in out and "120 GB" in out


@pytest.mark.parametrize("flags", [(), ("--dry-run",)])
def test_inconsistent_munge_thresholds_are_a_usage_error(env, flags):
    env.rows = [_row(1, munge_maf_min=0.001), *[_row(i) for i in range(2, 7)]]
    result = env.run(*flags)
    assert result.exit_code == 2, result.output
    assert "munge_maf_min must be the same on every file" in result.output
    assert "Traceback" not in result.output
    assert isinstance(result.exception, SystemExit)    # a click usage error, not an uncaught ManifestError
    _assert_no_aws_calls(env)


def test_refuses_below_min_files(env):
    env.rows = _rows(5)
    result = env.run()
    assert result.exit_code == 2
    assert "5 files; need at least 6" in result.output
    _assert_no_aws_calls(env)
    env.run("--dry-run")
    _assert_no_aws_calls(env)


def test_no_candidates(env):
    env.rows = []
    result = env.run()
    assert result.exit_code == 2
    assert "0 files; need at least 6" in result.output
    _assert_no_aws_calls(env)


def test_unknown_file_id(env):
    result = env.run("--file-id", "bogus")
    assert result.exit_code != 0
    assert "bogus" in result.output
    _assert_no_aws_calls(env)


def test_file_id_restricts_the_selection(env):
    env.rows = _rows(8)
    result = env.run("--dry-run", "--file-id", "f1", "--file-id", "f2")
    assert result.exit_code == 2                      # two files is below min_files
    assert "2 files; need at least 6" in result.output
    _assert_no_aws_calls(env)


def test_submit_uploads_manifest_and_submits(env):
    result = env.run()
    assert result.exit_code == 0, result.output
    put, job = env.s3.put_object.call_args, env.batch.submit_job.call_args
    assert put.kwargs["Bucket"] == QA_BUCKET
    key = put.kwargs["Key"]
    assert key.startswith("sgc/mrmega-test/") and key.endswith("/manifest.json")
    manifest = json.loads(put.kwargs["Body"])
    validate_manifest(manifest)
    assert manifest["phenotype"] == "BMI" and manifest["source_db"] == QA_DB and manifest["bucket"] == QA_BUCKET
    assert manifest["git_sha"] == "abc123"
    assert [f["file_id"] for f in manifest["files"]] == [f"f{i}" for i in range(1, 7)]
    test_id = manifest["test_id"]
    assert key == f"sgc/mrmega-test/{test_id}/manifest.json"
    assert job.kwargs["jobDefinition"] == "sgc-gwas-mrmega-job" and job.kwargs["jobQueue"] == "sgc-gwas-qc-plots-queue"
    assert job.kwargs["jobName"] == f"sgc-mrmega-{test_id}"
    assert job.kwargs["parameters"] == {"manifest": f"s3://{QA_BUCKET}/{key}",
                                        "out-prefix": f"s3://{QA_BUCKET}/sgc/mrmega-test/{test_id}/"}
    assert job.kwargs["tags"] == {"project": "sgc-mrmega-test", "test_id": test_id}
    assert job.kwargs["propagateTags"] is True
    assert "job-123" in result.output
    assert "aws batch describe-jobs --jobs job-123" in result.output
    out = f"s3://{QA_BUCKET}/sgc/mrmega-test/{test_id}/"
    assert f"aws s3 cp --recursive {out} ~/mrmega-test/{test_id}/" in result.output
    # the destination is outside the repo: a relative one would put multi-GB results in the working tree, where
    # `git add .` and `docker build .` (the repo root is the build context) would pick them up
    download = next(line for line in result.output.splitlines() if "aws s3 cp" in line)
    assert download.split()[-1].startswith("~/mrmega-test/")
    assert f"aws s3 rm --recursive {out}" in result.output


def test_test_id_and_created_at_share_one_moment(env):
    env.run()
    manifest = json.loads(env.s3.put_object.call_args.kwargs["Body"])
    stamp = manifest["created_at"]                           # e.g. 2026-11-30T14:05:09+00:00
    compact = re.sub(r"[-:]", "", stamp[:19])
    assert manifest["test_id"].startswith(f"BMI-{compact}-")
    assert stamp.endswith("+00:00")


def test_job_overrides(env):
    env.run("--job-queue", "q2", "--job-definition", "d2")
    job = env.batch.submit_job.call_args
    assert job.kwargs["jobQueue"] == "q2" and job.kwargs["jobDefinition"] == "d2"


def test_options_pass_through(env):
    env.rows = _rows(7)
    result = env.run("--pc", "4")
    assert result.exit_code == 0, result.output
    options = json.loads(env.s3.put_object.call_args.kwargs["Body"])["options"]
    assert options["pc"] == 4 and options["min_files"] == 7
    assert options["input_mode"] == "qt" and options["filters"] == []


def test_every_option_flag_reaches_the_manifest(env):
    result = env.run("--pc", "3", "--input-mode", "or", "--gc", "--gco", "--threshold", "0.5",
                     "--filter", "INFO>0.4", "--filter", "EAF>=0.01", "--min-files", "6")
    assert result.exit_code == 0, result.output
    assert json.loads(env.s3.put_object.call_args.kwargs["Body"])["options"] == {
        "pc": 3, "input_mode": "or", "gc": True, "gco": True, "threshold": 0.5,
        "filters": ["INFO>0.4", "EAF>=0.01"], "min_files": 6}


def test_no_gc_is_accepted(env):
    result = env.run("--no-gc", "--no-gco", "--dry-run")
    assert result.exit_code == 0, result.output
    assert "--gc" not in result.output.replace("--gco", "")


def test_bad_option_is_a_usage_error(env):
    result = env.run("--pc", "0")
    assert result.exit_code == 2
    assert "pc must be a positive integer" in result.output and "Traceback" not in result.output
    result = env.run("--filter", "nonsense")
    assert result.exit_code == 2 and "filter" in result.output
    _assert_no_aws_calls(env)


@pytest.mark.parametrize("phenotype", ["bmi", "BMI X", "", "BMI-1"])
def test_bad_phenotype_is_a_usage_error_before_any_query(env, phenotype):
    result = env.run(phenotype=phenotype)
    assert result.exit_code == 2
    assert "phenotype" in result.output and "Traceback" not in result.output
    env.fetch.assert_not_called()
    _assert_no_aws_calls(env)


def test_refuses_when_db_connection_is_set(monkeypatch):
    monkeypatch.setenv("DATA_REGISTRY_DB_CONNECTION", "mysql+pymysql://root@localhost/dataregistry")
    fetch = MagicMock()
    monkeypatch.setattr(sub, "fetch_rows", fetch)
    with pytest.raises(click.UsageError, match="unset DATA_REGISTRY_DB_CONNECTION"):
        sub._engine(QA_DB)
    result = CliRunner().invoke(main, ["--phenotype", "BMI", "--db-name", QA_DB, "--bucket", QA_BUCKET])
    assert result.exit_code == 2 and "unset DATA_REGISTRY_DB_CONNECTION" in result.output
    fetch.assert_not_called()


def test_engine_reads_qa_through_the_db_name_env(monkeypatch):
    monkeypatch.delenv("DATA_REGISTRY_DB_CONNECTION", raising=False)
    monkeypatch.setenv("DATA_REGISTRY_DB_NAME", "something_else")
    import dataregistry.api.db as db
    seen = {}

    class FakeDB:
        def get_engine(self):
            seen["name"] = os.environ["DATA_REGISTRY_DB_NAME"]
            return "the-engine"
    monkeypatch.setattr(db, "DataRegistryReadWriteDB", FakeDB)
    assert sub._engine(QA_DB) == "the-engine"
    assert seen["name"] == QA_DB


def test_memory_estimate():
    files = [{"munge_n_out": 10_000_000}, {"munge_n_out": 20_000_000}]
    assert memory_estimate_gb(files) == pytest.approx((8.64, 12.96))


def test_memory_estimate_counts_none_as_zero_and_handles_no_files():
    assert memory_estimate_gb([{"munge_n_out": None}, {"munge_n_out": 10_000_000}]) == pytest.approx((4.32, 4.32))
    assert memory_estimate_gb([]) == (0.0, 0.0)


def test_restrict():
    files = [{"file_id": "a"}, {"file_id": "b"}, {"file_id": "c"}]
    skipped = [{"file_id": "d", "reason": "not munged"}]
    assert restrict(files, skipped, ()) == files
    assert restrict(files, skipped, ("c", "a")) == [{"file_id": "a"}, {"file_id": "c"}]    # selection order is kept
    with pytest.raises(click.UsageError, match="d.*not munged"):
        restrict(files, skipped, ("a", "d"))
    with pytest.raises(click.UsageError, match="bogus"):
        restrict(files, skipped, ("bogus",))


def test_submit_returns_the_job_id():
    s3, batch = MagicMock(), MagicMock()
    batch.submit_job.return_value = {"jobId": "j9"}
    manifest = {"test_id": "BMI-20261130T010203-abcd", "bucket": QA_BUCKET}
    assert submit(manifest=manifest, s3=s3, batch=batch, job_queue="q", job_definition="d") == "j9"
    assert s3.put_object.call_args.kwargs["Key"] == "sgc/mrmega-test/BMI-20261130T010203-abcd/manifest.json"


@pytest.fixture
def tmp_repo(tmp_path, monkeypatch):
    """A tiny git repo with one commit holding sgc_mrmega/a.py, standing in for the code's repo."""
    def git(*args):
        subprocess.run(["git", "-c", "user.name=t", "-c", "user.email=t@t", "-c", "commit.gpgsign=false", *args],
                       cwd=tmp_path, check=True, capture_output=True)
    git("init", "-q")
    (tmp_path / "sgc_mrmega").mkdir()
    (tmp_path / "sgc_mrmega" / "a.py").write_text("x = 1\n")
    git("add", "sgc_mrmega/a.py")
    git("commit", "-q", "-m", "init")
    monkeypatch.setattr(sub, "_REPO", tmp_path)
    return tmp_path


def test_git_sha_is_clean_for_a_clean_tree(tmp_repo):
    assert re.fullmatch(r"[0-9a-f]{40}", git_sha())


def test_git_sha_ignores_untracked_files_outside_the_package(tmp_repo):
    (tmp_repo / "docs").mkdir()
    (tmp_repo / "docs" / "plan.md").write_text("notes\n")
    (tmp_repo / ".superpowers").mkdir()
    (tmp_repo / ".superpowers" / "ledger.md").write_text("notes\n")
    (tmp_repo / "README.md").write_text("changed outside the package\n")
    assert re.fullmatch(r"[0-9a-f]{40}", git_sha())


def test_git_sha_marks_a_modified_file_in_the_package(tmp_repo):
    (tmp_repo / "sgc_mrmega" / "a.py").write_text("x = 2\n")
    assert re.fullmatch(r"[0-9a-f]{40}-dirty", git_sha())


def test_git_sha_marks_an_untracked_file_in_the_package(tmp_repo):
    (tmp_repo / "sgc_mrmega" / "new.py").write_text("y = 1\n")
    assert re.fullmatch(r"[0-9a-f]{40}-dirty", git_sha())


def test_git_sha_in_this_repo():
    assert re.fullmatch(r"[0-9a-f]{40}(-dirty)?", git_sha())
