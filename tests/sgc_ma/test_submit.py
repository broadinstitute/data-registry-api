import os
from unittest.mock import MagicMock

from click.testing import CliRunner

from sgc_ma import submit_ma_batch as smb
from sgc_ma.select import METAL_JOB_DEFINITION
from sgc_ma.submit_ma_batch import submit

def test_submit_dry_run_lists_only(monkeypatch):
    monkeypatch.setattr("sgc_ma.submit_ma_batch.select_cohorts",
                        lambda e, p, a, s: [{"dataset": "A"}, {"dataset": "B"}])
    batch = MagicMock()
    job = submit(engine=None, batch=batch, phenotype="ATOPIC_DERM", ancestry="EUR",
                 bucket="dig-data-registry", db_name="dataregistry", dry_run=True)
    assert job is None
    batch.submit_job.assert_not_called()

def test_submit_submits_job(monkeypatch):
    monkeypatch.setattr("sgc_ma.submit_ma_batch.select_cohorts",
                        lambda e, p, a, s: [{"dataset": "A", "file_id": "f1"},
                                        {"dataset": "B", "file_id": "f2"}])
    mock_query = MagicMock()
    monkeypatch.setattr("sgc_ma.submit_ma_batch.query", mock_query)

    calls = []
    mock_query.insert_sgc_ma_run.return_value = "run-abc"
    mock_query.insert_sgc_ma_run.side_effect = lambda *a, **kw: (calls.append("insert_run"), "run-abc")[1]

    batch = MagicMock()

    def _submit_job(**kw):
        calls.append("submit_job")
        return {"jobId": "job-123"}
    batch.submit_job.side_effect = _submit_job

    job = submit(engine=None, batch=batch, phenotype="ATOPIC_DERM", ancestry="EUR",
                 bucket="dig-data-registry", db_name="dataregistry", dry_run=False)
    assert job == "job-123"
    assert batch.submit_job.call_args.kwargs["parameters"]["run-id"] == "run-abc"

    # PENDING run row must be created before the Batch job is submitted
    assert calls == ["insert_run", "submit_job"]
    mock_query.insert_sgc_ma_run.assert_called_once_with(
        None, "ATOPIC_DERM", "EUR", sex="All", run_type="auto",
        dataset_file_ids=["f1", "f2"], maf_min=0.005, info_min=0.3)
    mock_query.update_sgc_ma_result.assert_called_once_with(
        None, "run-abc", status="PENDING", batch_job_id="job-123")


def _env_of(batch):
    return batch.submit_job.call_args.kwargs["containerOverrides"]["environment"]


def test_submit_run_sets_the_overlap_switch_only_when_asked(monkeypatch):
    monkeypatch.setattr(smb, "query", MagicMock())
    batch = MagicMock()
    batch.submit_job.return_value = {"jobId": "job-1"}
    smb.submit_run(engine=None, batch=batch, run_id="r1", bucket="b", db_name="dataregistry_qa")
    assert _env_of(batch) == [{"name": "DATA_REGISTRY_DB_NAME", "value": "dataregistry_qa"}]
    smb.submit_run(engine=None, batch=batch, run_id="r1", bucket="b", db_name="dataregistry_qa",
                   overlap_sensitivity=True)
    assert _env_of(batch) == [{"name": "DATA_REGISTRY_DB_NAME", "value": "dataregistry_qa"},
                              {"name": "SGC_METAL_OVERLAP_SENSITIVITY", "value": "1"}]


def test_submit_dry_run_lists_weights_with_the_flag(monkeypatch, capsys):
    monkeypatch.setattr(smb, "select_cohorts", lambda e, p, a, s: [
        {"dataset": "A", "file_id": "f1", "cases": 2000, "controls": 8000},
        {"dataset": "B", "file_id": "f2", "cases": None, "controls": 6000}])
    batch = MagicMock()
    assert smb.submit(engine=None, batch=batch, phenotype="PSOR", ancestry="EUR", bucket="b",
                      db_name="dataregistry_qa", dry_run=True, overlap_sensitivity=True) is None
    out = capsys.readouterr().out
    assert "6400.00" in out and "no case/control count" in out
    batch.submit_job.assert_not_called()


def test_submit_dry_run_lists_no_weights_without_the_flag(monkeypatch, capsys):
    monkeypatch.setattr(smb, "select_cohorts", lambda e, p, a, s: [
        {"dataset": "A", "file_id": "f1", "cases": 2000, "controls": 8000}])
    smb.submit(engine=None, batch=MagicMock(), phenotype="PSOR", ancestry="EUR", bucket="b",
               db_name="dataregistry_qa", dry_run=True)
    assert capsys.readouterr().out == "PSOR/EUR/All: 1 cohorts\n  A\n"


def test_submit_passes_the_flag_through_to_the_batch_job(monkeypatch):
    monkeypatch.setattr(smb, "select_cohorts", lambda e, p, a, s: [{"dataset": "A", "file_id": "f1"}])
    monkeypatch.setattr(smb, "query", MagicMock(**{"insert_sgc_ma_run.return_value": "run-abc"}))
    batch = MagicMock()
    batch.submit_job.return_value = {"jobId": "job-1"}
    assert smb.submit(engine=None, batch=batch, phenotype="PSOR", ancestry="EUR", bucket="b",
                      db_name="dataregistry_qa", dry_run=False, overlap_sensitivity=True) == "job-1"
    assert {"name": "SGC_METAL_OVERLAP_SENSITIVITY", "value": "1"} in _env_of(batch)


def _cli_submit_kwargs(monkeypatch, *flags):
    """Invoke main against the METAL job definition with stand-ins for the database, AWS and submit; the
    keyword arguments submit received."""
    monkeypatch.setattr(smb, "JOB_DEFINITION", METAL_JOB_DEFINITION)
    monkeypatch.setenv("DATA_REGISTRY_DB_NAME", "untouched")   # main exports --db-name; restored after the test
    monkeypatch.setattr("dataregistry.api.db.DataRegistryReadWriteDB", MagicMock())
    monkeypatch.setattr(smb.boto3, "client", MagicMock())
    seen = {}

    def fake_submit(*, overlap_sensitivity=False, **kw):       # the real submit's default
        seen.update(kw, overlap_sensitivity=overlap_sensitivity)
    monkeypatch.setattr(smb, "submit", fake_submit)
    res = CliRunner().invoke(smb.main, ["--phenotype", "PSOR", "--ancestry", "EUR", "--bucket", "b",
                                        "--db-name", "dataregistry_qa", *flags])
    assert res.exit_code == 0, res.output
    return seen


def test_cli_passes_the_overlap_flag_to_submit(monkeypatch):
    seen = _cli_submit_kwargs(monkeypatch, "--overlap-sensitivity", "--dry-run")
    assert seen["overlap_sensitivity"] is True and seen["dry_run"] is True


def test_cli_without_the_overlap_flag_passes_false(monkeypatch):
    seen = _cli_submit_kwargs(monkeypatch, "--dry-run")
    assert seen["overlap_sensitivity"] is False and seen["dry_run"] is True


def test_cli_refuses_the_flag_for_the_old_worker(monkeypatch):
    monkeypatch.setattr(smb, "JOB_DEFINITION", "sgc-gwas-ma-job")
    # the refusal comes before the database name is exported and before any AWS client is made
    monkeypatch.setenv("DATA_REGISTRY_DB_NAME", "untouched")
    monkeypatch.setattr(smb.boto3, "client", MagicMock(side_effect=AssertionError("AWS client made")))
    res = CliRunner().invoke(smb.main, ["--phenotype", "PSOR", "--ancestry", "EUR", "--bucket", "b",
                                        "--db-name", "dataregistry_qa", "--overlap-sensitivity", "--dry-run"])
    assert res.exit_code == 2 and "sgc-gwas-metal-job" in res.output
    assert os.environ["DATA_REGISTRY_DB_NAME"] == "untouched"
