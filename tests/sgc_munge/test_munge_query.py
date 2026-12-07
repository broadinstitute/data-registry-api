from unittest.mock import MagicMock
import json, pytest
from dataregistry.api import query

def _engine_capturing():
    conn = MagicMock(); conn.execute.return_value.rowcount = 1
    eng = MagicMock(); eng.connect.return_value.__enter__.return_value = conn
    return eng, conn

def test_update_writes_only_non_none_and_json_dumps_n_dropped():
    eng, conn = _engine_capturing()
    query.update_sgc_munge_result(eng, "f"*32, status="SUCCEEDED", n_in=10, n_dropped={"maf": 2}, error_message=None)
    sql = str(conn.execute.call_args.args[0]); params = conn.execute.call_args.args[1]
    assert "n_in = :n_in" in sql and "n_dropped = :n_dropped" in sql and "error_message" not in sql
    assert params["n_dropped"] == json.dumps({"maf": 2}) and params["status"] == "SUCCEEDED"

def test_update_accepts_engine_field():
    eng, conn = _engine_capturing()
    query.update_sgc_munge_result(eng, "f"*32, status="SUCCEEDED", engine="x")
    sql = str(conn.execute.call_args.args[0]); params = conn.execute.call_args.args[1]
    assert "engine = :engine" in sql and params["engine"] == "x"

def test_update_unknown_field_rejected():
    eng, _ = _engine_capturing()
    with pytest.raises(ValueError):
        query.update_sgc_munge_result(eng, "f"*32, status="RUNNING", bogus=1)

def test_update_zero_rows_raises():
    eng, conn = _engine_capturing(); conn.execute.return_value.rowcount = 0
    with pytest.raises(ValueError, match="No sgc_gwas_munge_results row"):
        query.update_sgc_munge_result(eng, "f"*32, status="RUNNING")

def test_insert_pending_is_upsert_reset():
    eng, conn = _engine_capturing()
    query.insert_sgc_munge_result_pending(eng, "f"*32)
    sql = str(conn.execute.call_args.args[0])
    assert "ON DUPLICATE KEY UPDATE" in sql and "standardised_s3_key=NULL" in sql.replace(" ", "") and "status='PENDING'" in sql.replace(" ", "")

def test_format_row_decodes_json_and_ids():
    d = query._format_sgc_munge_row({"id": b"a"*32, "file_id": b"b"*32, "n_dropped": '{"maf": 1}'})
    assert d["id"] == "a"*32 and d["n_dropped"] == {"maf": 1}

def test_update_clear_error_sets_error_message_null():
    eng, conn = _engine_capturing()
    query.update_sgc_munge_result(eng, "f"*32, status="RUNNING", batch_job_id="j", clear_error=True)
    sql = str(conn.execute.call_args.args[0]); params = conn.execute.call_args.args[1]
    assert "error_message = NULL" in sql and "error_message" not in params
    assert "batch_job_id = :batch_job_id" in sql

def test_update_without_clear_error_leaves_error_message():
    eng, conn = _engine_capturing()
    query.update_sgc_munge_result(eng, "f"*32, status="RUNNING", batch_job_id="j")
    assert "error_message" not in str(conn.execute.call_args.args[0])

def test_update_clear_error_with_error_message_rejected():
    eng, _ = _engine_capturing()
    with pytest.raises(ValueError, match="clear_error"):
        query.update_sgc_munge_result(eng, "f"*32, status="FAILED", error_message="x", clear_error=True)


# ---- get_sgc_munge_results_for_files (batched, for the forest-plot lookup) -------------------------

def _select_engine(rows):
    """A MagicMock engine whose SELECT returns `rows` (dicts)."""
    conn = MagicMock()
    conn.execute.return_value.fetchall.return_value = [MagicMock(_mapping=r) for r in rows]
    eng = MagicMock(); eng.connect.return_value.__enter__.return_value = conn
    return eng, conn

def test_munge_results_for_files_uses_expanding_in():
    rows = [{"id": b"a"*32, "file_id": b"1"*32, "status": "SUCCEEDED", "n_dropped": '{"maf": 1}'},
            {"id": b"b"*32, "file_id": b"2"*32, "status": "FAILED", "n_dropped": None}]
    eng, conn = _select_engine(rows)
    out = query.get_sgc_munge_results_for_files(eng, ["1"*32, "2"*32])
    stmt, params = conn.execute.call_args.args[0], conn.execute.call_args.args[1]
    assert "FROM sgc_gwas_munge_results mu" in str(stmt) and "mu.file_id IN" in str(stmt)
    assert stmt._bindparams["ids"].expanding is True
    assert params == {"ids": ["1"*32, "2"*32]}
    assert list(out) == ["1"*32, "2"*32]                                  # keyed by the hex file_id
    assert out["1"*32]["id"] == "a"*32 and out["1"*32]["n_dropped"] == {"maf": 1}
    assert out["2"*32]["status"] == "FAILED"
    assert conn.execute.call_count == 1                                   # one query, however many ids

def test_munge_results_for_files_empty_skips_db():
    eng = MagicMock()
    assert query.get_sgc_munge_results_for_files(eng, []) == {}
    eng.connect.assert_not_called()

def test_munge_results_for_files_round_trips_on_the_local_db(api_client):
    import json, uuid
    from sqlalchemy import text
    from dataregistry.api.db import DataRegistryReadWriteDB
    from dataregistry.api.model import SGCCohort
    engine = DataRegistryReadWriteDB().get_engine()
    cohort_id = query.upsert_sgc_cohort(engine, SGCCohort(
        name="BatchMungeCohort", uploaded_by="t", total_sample_size=10, number_of_males=5, number_of_females=5))
    ids = [uuid.uuid4().hex for _ in range(3)]
    with engine.connect() as c:
        for i, fid in enumerate(ids):
            c.execute(text("""INSERT INTO sgc_gwas_files
                (id, cohort_id, dataset, phenotype, ancestry, file_name, file_size, s3_path,
                 uploaded_at, uploaded_by, column_mapping, metadata)
                VALUES (:id,:coh,:ds,'PSOR','EUR','f',1,'s3://x',NOW(),'t','{}',:meta)"""),
                {"id": fid, "coh": cohort_id, "ds": f"DS.{i}", "meta": json.dumps({"sex": "All"})})
        c.commit()
    for fid in ids:
        query.insert_sgc_munge_result_pending(engine, fid)
    query.update_sgc_munge_result(engine, ids[0], status="SUCCEEDED", standardised_s3_key="munge/x/standardised.tsv.gz")
    out = query.get_sgc_munge_results_for_files(engine, [ids[0], ids[2], "0"*32])
    assert set(out) == {ids[0], ids[2]}                                    # an unknown id is just missing
    assert out[ids[0]]["status"] == "SUCCEEDED" and out[ids[0]]["standardised_s3_key"] == "munge/x/standardised.tsv.gz"
    assert out[ids[2]]["status"] == "PENDING" and out[ids[2]]["file_id"] == ids[2]
    assert out[ids[0]]["updated_at"] is not None
