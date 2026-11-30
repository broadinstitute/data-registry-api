# sgc_mrmega: MR-MEGA test-run harness

Runs MR-MEGA v0.2 plus the authors' `fixP.r`
over one phenotype's munged, ancestry-stratified GWAS files, as an AWS Batch job,
to measure peak memory, runtime and cost on real data before the real (January)
run is sized. MR-MEGA is the second multi-ancestry method the SGC paper compares
with the METAL "Combined" meta-analysis.

**Status: Phase 1, branch-only.** This code lives on the `sgc-mrmega` branch and
is not merged. Nothing here touches the QA or prod API, adds a database table or
column, or writes a database row. It is QA-only: the driver refuses any database
or bucket other than QA, and the job's IAM role can reach only the QA bucket.

How it works:

- `submit_mrmega_test.py` (the driver, run on your machine) reads one phenotype's
  candidate files from the QA database, read-only, writes a `manifest.json` to
  `s3://dig-data-registry-qa/sgc/mrmega-test/<test_id>/`, and submits the Batch job.
- `run_mrmega.py` (the worker, in the image) reads the manifest, downloads and
  converts each munged file to MR-MEGA's input format, runs MR-MEGA, uploads the raw
  result as a checkpoint, runs `fixP.r`, summarises, and uploads
  `mrmega.result.gz`, `mrmega.log`, `mrmega.in`, `mrmega.stdout`, `fixp.stdout` and
  `summary.json` under the same prefix. It has no database access. The driver-only
  modules (`select.py`, `submit_mrmega_test.py`) are copied into the image but never
  imported there.
- `summary.json` records per-step time and peak memory, marker counts (including the
  `Ncohort` histogram), the fixP check, task CPU and memory, and a list-price cost.

## Provenance of the tools

| Tool | Source | sha256 |
|---|---|---|
| MR-MEGA v0.2 (source zip) | https://tools.gi.ut.ee/tools/MR-MEGA_v0.2.zip | `e91eb5bdba0a398619e6cd98c351ea72d94e09d6f5a1d25bb7da8a66da938ffe` |
| `fixP.r` (vendored unmodified at `sgc_mrmega/fixP.r`) | https://tools.gi.ut.ee/tools/fixP.r | `b90323e4ec16984e4ff25351ddf472c5b90e2886e1722df8da0c37388af6b014` |

The Dockerfile downloads the zip and checks it against its hash
(`sha256sum -c`), so a changed file fails the build. The sources sit at the zip
root, next to a `__MACOSX/` folder that the build ignores. `make` compiles them with
a single `g++ ... -O1 -lz -o MR-MEGA` line.

Compiler: the unmodified source compiles as is with bookworm's g++ 12.2.0 and the
Makefile's own flags, so the Dockerfile runs plain `make`. If a later base image ever
breaks the compile, change the compile command in the Dockerfile (for example by
passing extra flags to `make`), never the downloaded source, and record why here.

`fixP.r` recomputes the three `P-value_*` columns of MR-MEGA's result as
`pchisq(chisq, ndf, lower.tail=FALSE)`, because MR-MEGA's own values bottom out at
about 1e-14. Its output spells the headers `P.value_*` (R's `read.table`
name-cleaning).

## MR-MEGA options

The options are data, not code: validated against this allowlist, recorded in the
manifest, and turned into the command line in a fixed order (the command is in
`summary.json`). Anything else is rejected, including `--name_*` (the converter owns
the column names), `--no_alleles`, `--precalculated` and `--debug`.

| Key | Driver flag | MR-MEGA flag | Values | Default |
|---|---|---|---|---|
| `pc` | `--pc N` | `--pc N` | integer >= 1 | 3 |
| `input_mode` | `--input-mode qt\|or` | `--qt` (qt) or none (or) | `qt` = BETA/SE, `or` = OR/OR_95L/OR_95U | `qt` |
| `gc` | `--gc/--no-gc` | `--gc` | genomic control on the inputs | off |
| `gco` | `--gco/--no-gco` | `--gco` | genomic control on the output | off |
| `threshold` | `--threshold X` | `-t X` | number in (0, 1], the p-value threshold for showing direction | MR-MEGA's own (flag omitted) |
| `filters` | `--filter "INFO>0.4"` (repeatable) | `-f "INFO>0.4"` | `COLUMN OP NUMBER`, OP one of `> < >= <= == !=`, COLUMN a column of the converted files other than the marker and alleles | none |
| `min_files` | `--min-files N` | none (driver rule) | integer >= `max(6, pc + 3)` | `max(6, pc + 3)` |

A marker is analysed only if it is in at least `pc + 3` files, which is 6 at the
default `--pc 3`.

## Job size and cost

The job definition is Fargate, 16 vCPU / 120 GiB memory (122880 MiB), 150 GiB
ephemeral storage, a 12 hour timeout and one attempt (never retried; a failed or
reclaimed run is resubmitted by hand). At list price (about $1.18/hour for that size)
the timeout caps a run at about $14. MR-MEGA is single-threaded; the 16 vCPUs buy the
memory ceiling and the parallel conversion. The four values are stack parameters
(`VCpus`, `MemoryMiB`, `EphemeralGiB`, `TimeoutSeconds`), so right-sizing from a
measured run is a stack update. Jobs run on the existing `sgc-gwas-qc-plots-queue`;
the stack creates no compute environment or queue.

## Operation

Prerequisites: AWS credentials for the shared account; **VPN on** for the QA database
reads; `DATA_REGISTRY_DB_CONNECTION` **unset** (the driver refuses to run when it is
set, since the database client would read that URL, such as a local docker MySQL,
instead of QA); and a clean `git status` under `sgc_mrmega/` so the recorded git sha
has no `-dirty` suffix. Run the driver from the repo root.

### Deploy the stack

Deploy before the first push; it creates the ECR repo, a role, a log group and the job
definition.

```bash
aws cloudformation deploy --stack-name sgc-gwas-mrmega \
  --template-file sgc_mrmega/sgc_gwas_mrmega.yml \
  --capabilities CAPABILITY_IAM --region us-east-1
```

### Build and push the image

Worker images are built manually (CI and the fabfile do not rebuild them), so a code
change here is inert until the image is rebuilt and pushed. The build context is the
repo root. Tag the image with the git sha, and also `latest`, which is what the job
definition runs. The image records `HEAD`'s sha, so the first line refuses to build
while `sgc_mrmega/` has uncommitted changes (an edited image would otherwise pass for
the committed code); if it prints its message, stop and commit first.

```bash
test -z "$(git status --porcelain -- sgc_mrmega)" || { echo "commit sgc_mrmega/ first"; false; }
SHA=$(git rev-parse HEAD)
ACCOUNT=$(aws sts get-caller-identity --query Account --output text)
REGISTRY=$ACCOUNT.dkr.ecr.us-east-1.amazonaws.com
REPO=$REGISTRY/sgc-gwas-mrmega-repo

aws ecr get-login-password --region us-east-1 | docker login --username AWS --password-stdin $REGISTRY
docker build -f sgc_mrmega/Dockerfile --build-arg GIT_SHA=$SHA -t $REPO:$SHA -t $REPO:latest .
docker push $REPO:$SHA
docker push $REPO:latest
```

The sha is written to `/usr/local/share/sgc_mrmega_git_sha.txt` in the image and
reported as `git_sha_image` in `summary.json`, next to the `git_sha_manifest` the
driver recorded, so a result traces to the exact unmerged commit.

### Dry run

Shows the selected files per ancestry (each line starts with the file id, which is what
`--file-id` takes), the skipped files and why, the options, the exact MR-MEGA command
and a memory estimate. It submits nothing and uploads nothing.

```bash
python -m sgc_mrmega.submit_mrmega_test --phenotype PSOR \
  --db-name dataregistry_qa --bucket dig-data-registry-qa --dry-run
```

### Smoke run

A cheap end-to-end check of the image, IAM, conversion, MR-MEGA, fixP and upload:
about six of the smallest files, one per ancestry, chosen from the dry-run listing
(the subset must still meet `min_files`). Repeat `--file-id` once per file.

```bash
python -m sgc_mrmega.submit_mrmega_test --phenotype PSOR \
  --db-name dataregistry_qa --bucket dig-data-registry-qa \
  --file-id <id1> --file-id <id2> --file-id <id3> --file-id <id4> --file-id <id5> --file-id <id6>
```

Once it has finished, check that the image is the code the driver recorded: in its
`summary.json` (see Download), `status` is `SUCCEEDED` and `git_sha_image` equals
`git_sha_manifest`. If they differ, or the manifest's sha ends in `-dirty`, the image was
built from other code than the driver saw; rebuild it from a clean `sgc_mrmega/` and
rerun the smoke run before the full run.

```bash
aws s3 cp s3://dig-data-registry-qa/sgc/mrmega-test/<test_id>/summary.json - |
  python -c 'import json, sys; s = json.load(sys.stdin); print(s["status"], s["git_sha_image"] == s["git_sha_manifest"])'
```

### Full run

All of the phenotype's selected files, default options (add the option flags above to
change them):

```bash
python -m sgc_mrmega.submit_mrmega_test --phenotype PSOR \
  --db-name dataregistry_qa --bucket dig-data-registry-qa
```

The driver prints the job id, the test id, and the status, download and clean-up
commands for it.

### Monitor

```bash
aws batch describe-jobs --jobs <job-id> --query 'jobs[0].[status,statusReason,container.exitCode]'
aws logs tail /aws/batch/sgc-gwas-mrmega --follow
```

The worker prints one line when each step starts and one when it ends, so the log shows
how far a run has got: `[mrmega] start mrmega`, then `[mrmega] done mrmega 5231.4s
peak_rss_mb=45678.9` (the largest peak of any child process so far, such as MR-MEGA, R
and the conversion workers, not the worker's own), or `[mrmega] failed mrmega ToolError
...` when a step fails. Follow them with
`aws logs tail /aws/batch/sgc-gwas-mrmega --follow | grep '\[mrmega\]'`.

Running out of memory is a valid result ("the memory was not enough"): report it, do
not retry. It shows up in one of two ways.

- Most likely, the kernel kills the biggest process, which is MR-MEGA or R (a child of
  the worker), not the worker. The worker survives, so the job exits with exit code 1
  and uploads a FAILED `summary.json` whose `failed_step` is `mrmega` or `fixp`, whose
  `error` ends with "(killed by signal 9 — likely out of memory)", and whose step
  records the peak memory it reached. The raw MR-MEGA result is kept when it was fixP
  that was killed.
- Only if the Python worker itself is killed does the job show exit code 137 with no
  `summary.json` update: no summary at all when that happened before MR-MEGA finished,
  or the RUNNING one the checkpoint uploaded.

Every other failure also uploads a FAILED `summary.json`, with the failing step and the
error, plus whichever logs exist, and keeps the raw MR-MEGA result if MR-MEGA itself had
finished.

### Download

```bash
aws s3 cp --recursive s3://dig-data-registry-qa/sgc/mrmega-test/<test_id>/ ~/mrmega-test/<test_id>/
```

Results are multi-GB, so download them outside the repo (as above, to `~/mrmega-test/`), never
to a path under the repo root: it is the Docker build context, and the directory is not in
`.gitignore` or `.dockerignore`. Sanity checks:

- `summary.json` has `status: SUCCEEDED`.
- The fixP check is plausible. `fixp_check.max_rel_diff_raw_p_gt_1e-12` below about 1e-4
  is a guide, not a hard rule: the synthetic end-to-end test already reached 2.4e-5,
  because MR-MEGA prints its p-values with 6 significant digits and its own computation
  has error besides. A value near or somewhat over 1e-4 is a reason to look at the
  p-values, not to fail the run. `n_values_changed` close to the total number of p-values
  (3 per marker) is expected, not a fault: fixP rewrites every one at full precision.
- The per-file PCs separate the ancestries.
- The smallest `P.value_association` values in `mrmega.result.gz` sit in the chr 6 HLA
  region.

### Clean up

Everything for a run lives under its prefix; remove it once the results are downloaded.

```bash
aws s3 rm --recursive s3://dig-data-registry-qa/sgc/mrmega-test/<test_id>/
```

### Tear down

Delete the stack, then force-delete the ECR repo. CloudFormation cannot delete a
repository that still holds images, so the stack delete removes the rest, ends
`DELETE_FAILED` on the repo, and needs a second delete once the repo is gone.

```bash
aws cloudformation delete-stack --stack-name sgc-gwas-mrmega --region us-east-1
aws cloudformation wait stack-delete-complete --stack-name sgc-gwas-mrmega --region us-east-1   # fails while the repo has images
aws ecr delete-repository --repository-name sgc-gwas-mrmega-repo --force --region us-east-1
aws cloudformation delete-stack --stack-name sgc-gwas-mrmega --region us-east-1
aws cloudformation wait stack-delete-complete --stack-name sgc-gwas-mrmega --region us-east-1
```

## Tests

```bash
pytest --noconftest tests/sgc_mrmega -q
```

The unit tests need no database or AWS credentials. `--noconftest` skips the repo's root
`conftest.py`, which wants a local MySQL.
