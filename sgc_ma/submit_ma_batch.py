"""Submit one bottom-line MA Batch job for a (phenotype, ancestry)."""
import os

import boto3
import click

from dataregistry.api import query
from sgc_ma.select import METAL_JOB_DEFINITION, select_cohorts
from sgc_metal.script import OVERLAP_ENV, effective_n

JOB_QUEUE = os.getenv("SGC_QC_PLOTS_JOB_QUEUE", "sgc-gwas-qc-plots-queue")
JOB_DEFINITION = os.getenv("SGC_MA_JOB_DEFINITION", "sgc-gwas-ma-job")
AWS_REGION = os.getenv("AWS_REGION", "us-east-1")


def submit_run(*, engine, batch, run_id, bucket, db_name, overlap_sensitivity=False):
    environment = [{"name": "DATA_REGISTRY_DB_NAME", "value": db_name}]
    if overlap_sensitivity:
        environment.append({"name": OVERLAP_ENV, "value": "1"})
    resp = batch.submit_job(
        jobName=f"sgc-ma-{run_id}"[:120],
        jobQueue=JOB_QUEUE, jobDefinition=JOB_DEFINITION,
        parameters={"run-id": run_id, "bucket": bucket},
        containerOverrides={"environment": environment},
    )
    query.update_sgc_ma_result(engine, run_id, status="PENDING", batch_job_id=resp["jobId"])
    return resp["jobId"]


def _weight_note(cohort):
    """What the overlap pass will weight this cohort by (effective N), or why it has no weight."""
    n = effective_n(cohort.get("cases"), cohort.get("controls"))
    return "no case/control count" if n is None else f"weight {n:.2f}"


def submit(*, engine, batch, phenotype, ancestry, sex="All", bucket, db_name, dry_run,
           overlap_sensitivity=False):
    cohorts = select_cohorts(engine, phenotype, ancestry, sex)
    click.echo(f"{phenotype}/{ancestry}/{sex}: {len(cohorts)} cohorts")
    for c in cohorts:
        click.echo(f"  {c['dataset']}  {_weight_note(c)}" if overlap_sensitivity else f"  {c['dataset']}")
    if dry_run:
        return None
    run_id = query.insert_sgc_ma_run(engine, phenotype, ancestry, sex=sex, run_type="auto",
                                     dataset_file_ids=[c["file_id"] for c in cohorts],
                                     maf_min=0.005, info_min=0.3)
    return submit_run(engine=engine, batch=batch, run_id=run_id, bucket=bucket, db_name=db_name,
                      overlap_sensitivity=overlap_sensitivity)


@click.command()
@click.option("--phenotype", required=True)
@click.option("--ancestry", required=True)
@click.option("--sex", default="All", show_default=True)
@click.option("--bucket", required=True)
@click.option("--db-name", required=True)
@click.option("--dry-run", is_flag=True, default=False)
@click.option("--overlap-sensitivity", is_flag=True, default=False,
              help="Also run the sample-overlap sensitivity pass (METAL worker only).")
def main(phenotype, ancestry, sex, bucket, db_name, dry_run, overlap_sensitivity):
    if overlap_sensitivity and JOB_DEFINITION != METAL_JOB_DEFINITION:
        raise click.UsageError(f"--overlap-sensitivity needs SGC_MA_JOB_DEFINITION={METAL_JOB_DEFINITION}")
    os.environ["DATA_REGISTRY_DB_NAME"] = db_name
    from dataregistry.api.db import DataRegistryReadWriteDB
    engine = DataRegistryReadWriteDB().get_engine()
    batch = boto3.client("batch", region_name=AWS_REGION)
    job = submit(engine=engine, batch=batch, phenotype=phenotype, ancestry=ancestry, sex=sex,
                 bucket=bucket, db_name=db_name, dry_run=dry_run, overlap_sensitivity=overlap_sensitivity)
    click.echo(f"submitted {job}" if job else "(dry-run)")


if __name__ == "__main__":
    main()
