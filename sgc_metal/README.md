# sgc_metal: METAL bottom-line meta-analysis worker

The meta-analysis (MA) stage of the SGC pipeline. For one phenotype/ancestry/sex
selection it takes the munged per-cohort GWAS, runs
[METAL](https://github.com/statgen/METAL) (release tag `2020-05-05`, built from
source in the image), then writes the combined results, Manhattan/QQ plots, a
summary and a top-loci table back to S3 and records the run in the database.
The worker reads phenotype, ancestry, selection and thresholds off the run row,
so it needs only `--run-id` and `--bucket`.

## Why a separate job definition

The existing `sgc-gwas-ma-job` definition points at the `sgc-gwas-ma-repo`
image, which is shared by QA and prod. Swapping that image in place would change
prod behaviour immediately. The METAL worker therefore has its own repo, role,
log group and job definition (`sgc-gwas-metal-job`), and the API host chooses
which one to submit to through the `SGC_MA_JOB_DEFINITION` environment variable.
Jobs still run on the existing `sgc-gwas-qc-plots-queue`; this stack creates no
compute environment or queue.

## Build and push

Worker images are built manually (CI and the fabfile do not rebuild them), so a
code change here is inert until the image is rebuilt and pushed. The build
context is the repo root, and compiling METAL takes a few minutes.

```bash
ACCOUNT=$(aws sts get-caller-identity --query Account --output text)
REGISTRY=$ACCOUNT.dkr.ecr.us-east-1.amazonaws.com

aws ecr get-login-password --region us-east-1 | docker login --username AWS --password-stdin $REGISTRY
docker build -f sgc_metal/Dockerfile -t sgc-gwas-metal .
docker tag sgc-gwas-metal:latest $REGISTRY/sgc-gwas-metal-repo:latest
docker push $REGISTRY/sgc-gwas-metal-repo:latest
```

The build checks out the `2020-05-05` tag and prints the METAL commit it got
(`git -C METAL rev-parse HEAD`, currently
`e2253cc3901df8403a331bd725d4d9fe1edfb19f`). The commit is also written to
`/usr/local/share/metal_commit.txt` in the image, and `summary.json`'s `engine`
field includes it, for example
`METAL 2020-05-05 (commit e2253cc3901df8403a331bd725d4d9fe1edfb19f)`. Both base
images are pinned to Debian bookworm.

## Deploy the stack

Deploy the stack (creating the ECR repo) before the first push:

```bash
aws cloudformation deploy --stack-name sgc-gwas-metal \
  --template-file sgc_metal/sgc_gwas_metal.yml \
  --capabilities CAPABILITY_IAM --region us-east-1
```

Job sizing: 4 vCPU, 30 GiB memory (the 4-vCPU Fargate maximum), 100 GiB
ephemeral storage, 6-hour timeout, 2 attempts (a retry overwrites the first
attempt's artifacts under the same `run_id` prefix). The sizing comes from
measurements of METAL 2020-05-05:

- Memory: METAL keeps every distinct marker in memory, about 500-550 bytes each,
  so 30 GiB fits roughly 45M distinct markers.
- Time: the main pass (`ANALYZE HETEROGENEITY`, which reads every input twice)
  takes about 12 µs per input line. The frequency pass, which runs only when some
  cohorts lack EAF, is a plain `ANALYZE` at about 7 µs per input line. A
  22-cohort bucket of 12M-row files is about 55 minutes plus 25 minutes of METAL.
- Disk: the worker deletes each staged input after the last pass that reads it,
  and deletes the raw per-pass tables once the final table is written.

Each run's `summary.json` records the actual cost under `metal_runs`, so the
sizing can be checked against real buckets (see below).

## Cut-over

The API reads its environment from `<checkout>/.env`: the systemd unit starts
`python -m dataregistry.main -e .env serve` from the checkout directory (see
`deploy/dr-api-dev.service` and `deploy/dr-api-prd.service`). For QA that file
is `/home/ec2-user/data-registry-api-qa/.env` and the unit is `dr-api-dev`.

1. Add `SGC_MA_JOB_DEFINITION=sgc-gwas-metal-job` to the `.env` file (QA first)
   and restart the service (`sudo systemctl restart dr-api-dev`). New MA runs
   submitted from the UI then use the METAL worker.

   The same variable also turns on munge gating in candidate selection
   (`sgc_ma.select.munge_required()`). With it set, only files with a
   `SUCCEEDED` munge result are MA candidates, both in the launch preview and in
   `submit_ma_batch`. Without it (the prod default, `sgc-gwas-ma-job`), selection
   is unchanged and the old worker reads the raw files. `SGC_MA_REQUIRE_MUNGE`
   overrides this when set: `1`/`true`/`yes` turns gating on, any other value
   turns it off, whatever the job definition.
2. From the CLI, set it per invocation:

```bash
SGC_MA_JOB_DEFINITION=sgc-gwas-metal-job python -m sgc_ma.submit_ma_batch \
  --phenotype <phenotype> --ancestry <ancestry> --sex <sex> \
  --bucket <bucket> --db-name <db-name>
```

### Thresholds

METAL applies no MAF or INFO filter of its own. The munge stage has already
filtered every input. So the run's `maf_min`/`info_min` (from the launch form,
default 0.005/0.3) must equal the thresholds recorded on each munged input's
`sgc_gwas_munge_results` row. If any munged input differs, the worker fails
straight away, before downloading anything, with a message that names the run's
thresholds and the first mismatching dataset. The fix is to re-munge with
`--force` or to launch with matching thresholds. Note that
`sgc_munge/submit_munge_batch.py` runs the munge worker with its defaults
(MAF >= 0.005, INFO >= 0.3), so in practice that means launching with those
values. The filter caveat in `summary.json` shows the thresholds that were
actually applied.

## Rollback

Remove `SGC_MA_JOB_DEFINITION` from the `.env` file and restart the API service.
Submissions go back to the default `sgc-gwas-ma-job`, and candidate selection
stops requiring munged files (unless `SGC_MA_REQUIRE_MUNGE` is set).

## Output layout

Everything is written under `sgc/ma/{phenotype}/{ancestry}/{run_id}/`:

| File | Contents |
| --- | --- |
| `metal.tbl.gz` | METAL's combined results, every variant (gzip). When only some cohorts report EAF, its four frequency columns come from the frequency pass (see `freq_source`) |
| `metal.pos.tsv.gz`, `metal.pos.tsv.gz.tbi` | `metal.tbl.gz`'s rows ordered by position, with a tabix index (see below). Used for single-variant forest-plot lookups |
| `metal.tbl.info` | METAL's column descriptions and input file list (see below) |
| `metal.log` | METAL's console log |
| `metal.txt` | The METAL script that was run |
| `metal_freq.tbl.gz`, `metal_freq.tbl.info`, `metal_freq.log`, `metal_freq.txt` | The frequency pass: METAL over only the cohorts that report EAF. Written only when some, but not all, used cohorts report EAF |
| `manhattan.png`, `qq.png` | Plots |
| `summary.json`, `summary.tsv` | Run summary (counts, genomic inflation lambda, per-cohort table) |
| `top_loci.tsv` | Lead variants of the top loci |
| `metal_overlap.*`, `overlap_vs_main.tsv` | The sample-overlap sensitivity pass. Written only when the pass is switched on (see "Overlap sensitivity pass") |

If a run fails, `metal.log`, `metal.txt`, `metal_freq.log` and `metal_freq.txt`
are still uploaded when METAL got far enough to write them.

The plots, lambda and top loci use only variants present in at least 2 cohorts;
`metal.tbl.gz` keeps all variants, including single-cohort ones.

`summary.json` also has these fields:

- `freq_source`: where the frequency columns come from. `pass1` means every used
  cohort reports EAF, so they come from the main pass. `pass2_eaf_cohorts` means
  they come from the frequency pass. `none` means no cohort reports EAF, so they
  are `NA`. The matching caveat says the same.
- `forest_index`: the name of the position-sorted, tabix-indexed results file
  (`metal.pos.tsv.gz`). If writing it failed, the run still succeeds, with no
  `forest_index` and a `forest_index_error` holding the error text instead.
- `metal_runs`: `{"main": {...}, "freq": {...} or null}`, each with
  `metal_elapsed_s` and `metal_peak_rss_mb`. The RSS figure is the peak over every
  child process so far, so `freq` reports the larger of the two passes (the largest
  of all three when the overlap sensitivity pass ran).
- `overlap_sensitivity`: present only when the overlap sensitivity pass was switched
  on. See "Overlap sensitivity pass".
- `per_cohort[].n_markers_processed`: the rows METAL kept from each cohort, taken
  from its `Processed N markers` log line.
- `per_cohort[].n_allele_mismatch`: the rows METAL dropped with
  `Bad alleles for marker ...` because their allele strings differ from the
  marker's first occurrence. The usual cause is an indel reported in another
  form, such as `TA/T` for `AT>A`: munge normalises `SNP_ID` but keeps the
  reported alleles. When the total is above 0, a caveat reports it.

### `metal.pos.tsv.gz`

`metal.tbl.gz` is in MarkerName order, so a variant cannot be looked up in it
without reading the whole file. `metal.pos.tsv.gz` holds the same rows (the final
table, with its frequency columns as in `metal.tbl.gz`), sorted by contig and
position, so one variant can be read through its tabix index.

- Header: `Chromosome`, `Position`, then METAL's columns (`MarkerName`, `Allele1`,
  ...). `Chromosome` and `Position` come from `MarkerName` (`chrom:pos:ref:alt`).
- Contigs are in the order `1..22, X, Y`; rows within a contig are sorted by
  numeric `Position`. Rows at the same position are ordered by their text.
- BGZF-compressed, so `gzip` and `zcat` still read it. The index is
  `metal.pos.tsv.gz.tbi`: tabix sequence column 1, position column 2, 1 header
  line skipped (`tabix -s 1 -b 2 -e 2 -S 1`).
- `summary.json` names the file in `forest_index`. Runs from before this file was
  added, and runs where writing it failed (`forest_index_error`), have no
  `forest_index` key and no `metal.pos.tsv.gz`.
- The sort runs on disk (coreutils `sort`, scratch under the work dir), so memory
  stays flat; METAL's table is about 5 GB uncompressed.

### `top_loci.tsv`

`beta` and `freq1` are the effect and frequency of `alt` (the allele in
`MarkerName`, `chrom:pos:ref:alt`). They are not oriented to METAL's `Allele1`:
METAL sorts each marker's alleles, so `Allele1` is the reference allele for about
half of the SNPs. `orientation` is `alt` when the worker could match `Allele1` to
`ref` or `alt`. For an indel reported in another form, the longer reported allele
is matched to the longer of `ref` and `alt`. When no match is possible, for
example with equal-length alleles that differ, `orientation` is `unresolved` and
`beta`/`freq1` are METAL's, for `allele1`. `allele1`/`allele2` are METAL's alleles
as printed.

METAL prints p-values below the double-precision range (for example
`6.41e-4346`). `pvalue_str` keeps METAL's string and `log10p` is computed exactly
from it. Significance and lead selection use `log10p`. `pvalue` (and the plots
and lambda) clamp such values to the smallest positive double, about `4.9e-324`.

## Overlap sensitivity pass (opt-in)

The main run uses `SCHEME STDERR`, which cannot account for sample overlap between
cohorts. The overlap sensitivity pass is a second METAL run over the same staged
inputs, in the same order, with `SCHEME SAMPLESIZE` and `OVERLAP ON`: METAL
estimates the overlap between cohorts from their Z-scores and corrects for it. It
is a side check. The main table, plots, top loci and database row are the same
with or without it. With it off, a run writes none of the files below and
`summary.json` has no `overlap_sensitivity` key.

### Switching it on

The pass runs only when asked for, per run, from the CLI:

```bash
SGC_MA_JOB_DEFINITION=sgc-gwas-metal-job python -m sgc_ma.submit_ma_batch \
  --phenotype <phenotype> --ancestry <ancestry> --bucket <bucket> --db-name <db-name> \
  --overlap-sensitivity
```

- The flag adds `SGC_METAL_OVERLAP_SENSITIVITY=1` to the job's container
  environment. The worker runs the pass when that variable is `1`, `true` or `yes`
  (any case).
- The CLI refuses the flag unless `SGC_MA_JOB_DEFINITION` is `sgc-gwas-metal-job`,
  because the old worker would ignore it. The refusal comes before any database or
  AWS call.
- Whenever the flag is given, with or without `--dry-run`, each listed cohort also
  shows the weight the pass would give it, or `no case/control count`.
- Runs launched from the UI never set it: the API submits the job without the flag.
- The worker image is shared by QA and prod, and the pass stays off unless the flag
  is given. Pushing the image changes nothing for a run that does not ask for it.
- A worker image built before this change ignores the variable: the run finishes
  with no `overlap_sensitivity` key in `summary.json` and no error. Rebuild and
  push the image first (see "Build and push").

The pass adds a second METAL run to the job (a plain `ANALYZE`, which reads each
input once), so the job takes longer and uses more scratch disk. It runs after the
main pass has succeeded and before any staged input is deleted, so the inputs stay
on disk until it has finished, and its raw table stays until it has been compared
with the top loci. The sizing under "Deploy the stack" was measured without the
pass. The pass's own time and memory are in `overlap_sensitivity.metal_run`.

### Weights

Each cohort gets the weight effective N = 4 / (1/cases + 1/controls), from its
case and control counts (the same counts `summary.json` reports per cohort),
rounded to 2 decimals. Counts are per cohort, not per variant. If any used cohort
lacks a positive case or control count, the pass is skipped and METAL is not run:
cohorts are never dropped, because the inputs must match the main run's.

### Files

Written under the run's prefix, next to the main outputs:

| File | Contents |
| --- | --- |
| `metal_overlap.tbl.gz` | METAL's sensitivity table, every variant (gzip) |
| `metal_overlap.tbl.info` | METAL's column notes and input file list |
| `metal_overlap.log` | METAL's console log; it holds the `Samples overlap for ...` lines |
| `metal_overlap.txt` | The METAL script that was run |
| `overlap_vs_main.tsv` | One row per row of `top_loci.tsv` (same order): the main result beside the sensitivity result |

If the run fails, `metal_overlap.log` and `metal_overlap.txt` are uploaded with the
other logs when METAL got far enough to write them.

`metal_overlap.tbl.gz` has ten columns: `MarkerName`, `Allele1`, `Allele2`,
`Weight`, `Zscore`, `N`, `P-value`, `Direction`, `Ncases`, `Ncontrols`. `Zscore` and
`Direction` are for `Allele1`. `N` is the overlap-corrected sample size: the sum of
the cohort weights less METAL's estimate of the overlap between each cohort and the
cohorts before it. `Weight` is the sum of the cohort weights plus METAL's overlap
adjustment terms (twice each of those estimates), so it is larger than the sum of
the weights wherever the overlap estimate is above 0. The uploaded
`metal_overlap.tbl.info`, written by METAL, describes `Weight` as "the sum of the
individual study weights", which is not accurate in this mode. `Ncases` and
`Ncontrols` are the per-marker sums of the cohorts' `N_CAS` and `N_CON`, as in the
main table. There are no effect size, standard error, frequency or heterogeneity
columns.

`overlap_vs_main.tsv` has these columns: `chromosome`, `position`, `ref`, `alt`,
`main_beta`, `main_se`, `main_zscore`, `main_pvalue`, `main_n_cohorts`,
`orientation`, `overlap_zscore`, `overlap_pvalue`, `overlap_n`, `overlap_weight`,
`overlap_direction`, `overlap_n_cohorts`.

- The `main_*` columns and `orientation` are the lead variant's row in
  `top_loci.tsv`. `main_zscore` is `beta / se` (`NA` when `se` is 0), and
  `main_pvalue` is its `pvalue_str`.
- `overlap_zscore` and `overlap_direction` are oriented to `alt`, like `beta` in
  `top_loci.tsv`. METAL's `Zscore` and `Direction` are for `Allele1`, so when
  `Allele1` is the reference allele the Z-score's sign is flipped, and
  `overlap_direction` is METAL's `Direction` with `+` and `-` swapped (`0` and `?`
  are kept). Both then describe the `alt` allele. A Z-score of zero is written
  `0.0`.
- Where `Allele1` cannot be matched to `ref` or `alt` (`orientation` is
  `unresolved`), neither is oriented: both are as METAL printed them, for METAL's
  `Allele1`, which can be read from `metal_overlap.tbl.gz`.
- `overlap_pvalue`, `overlap_n` and `overlap_weight` are METAL's `P-value`, `N` and
  `Weight` for that variant, and `overlap_n_cohorts` is the number of cohorts in
  `overlap_direction` that report it.
- A lead variant missing from the sensitivity table has `NA` in every `overlap_*`
  column.

### The `overlap_sensitivity` block in `summary.json`

The block has one of three forms. The run is `SUCCEEDED` in all three, so read
`summary.json` to see what the pass did.

- Success: `scheme` (`SAMPLESIZE`), `overlap` (`ON`), `zcutoff` (`1.0`, METAL's
  default; the script sets none), `weight` (the weight rule above), then:
  - `per_cohort`: one entry per input, in `PROCESS` order, with `dataset`,
    `file_id`, `weight`, and the overlap METAL estimated when it added that cohort
    to the cohorts before it. METAL makes one estimate per bin of weight (see the
    caveats). `n_bins` is the number of bins it estimated over, `n_null_markers`
    the markers those estimates are based on, `rho_mean` the mean estimate
    weighted by marker count, `rho_max` the largest bin estimate, and
    `rho_max_n_markers` the markers that estimate is based on (the largest count
    if several bins share the largest estimate). The first cohort has no
    estimate: `0`, `0`, `null`, `null`, `null`. The per-bin lines are in
    `metal_overlap.log`.
  - `n_variants`: the rows of the sensitivity table. `n_variants_2plus`,
    `lambda_gc` and `n_genome_wide_sig` use only the variants present in at least 2
    cohorts, as for the main run, with the same 5e-8 threshold. `lambda_gc` is
    `null` when there are none.
  - `n_leads_compared` and `n_leads_missing`: the `top_loci.tsv` rows found in the
    sensitivity table and not found in it.
  - `metal_run`: `metal_elapsed_s` and `metal_peak_rss_mb`, as in `metal_runs`.
    The RSS figure is the peak over every METAL child so far, so it is at least the
    main pass's figure. For the same reason, with the pass on, `metal_runs.freq`
    reports the largest of all three passes.
- Skipped: `{"skipped": true, "reason": "..."}`. METAL was not run, so there are no
  `metal_overlap.*` files and no `overlap_vs_main.tsv`. The reason names the first
  cohort without a positive case and control count.
- Error: `{"error": "..."}`, the error text capped at 4000 characters. The pass
  failed, for example because METAL exited non-zero or dropped an input, or a
  result file could not be read or compared. The run still succeeds with its main
  outputs. `metal_overlap.tbl.gz`, `metal_overlap.tbl.info` and
  `overlap_vs_main.tsv` are removed, while `metal_overlap.log` and
  `metal_overlap.txt` are kept if METAL got far enough to write them.

### Caveats

- The weights are effective N from cohort-level counts. It is the usual choice for
  case-control studies; total N would weight cohorts with unbalanced case and
  control counts more heavily.
- The overlap is estimated, not declared. For each cohort added, METAL compares its
  Z-scores with those of the cohorts before it, using only variants with |Z| < 1 in
  both (`ZCUTOFF`, left at METAL's default of 1), and sets negative estimates to 0.
  It makes one estimate per bin of weight. The bins are 1000 wide (fixed in METAL),
  on each variant's total once the cohort is added: the running total METAL holds
  for the variant from the cohorts already processed, plus the added cohort's
  weight. For the second cohort the running total is the first cohort's weight; from
  the third cohort on it is the overlap-corrected N so far. A variant that none of
  the earlier cohorts reported is not binned for that cohort, as there is nothing to
  compare or correct. For example, a variant in cohorts weighted 6400 and then 4800 is in the bin
  `11000<=WEIGHT<12000` when the second is added. Cohorts whose weights sum to
  less than 1000 put every variant in one bin. The result depends on the cohort
  order, which is by dataset name.
- An estimate from a bin with few markers is unreliable, and METAL still applies it
  to every variant in that bin. Read `rho_max` together with `rho_max_n_markers`,
  and check the per-bin lines in `metal_overlap.log` before reading anything into a
  lead whose significance changes.
- The Z-scores come from each cohort's reported P-value and the sign of its Beta,
  not from Beta/SE. They can differ from `main_zscore`.
- The sensitivity table has no effect size, standard error, frequency or
  heterogeneity columns. METAL's frequency average is wrong under `OVERLAP ON`, so
  the script leaves it out. Those columns stay in `metal.tbl.gz`.
- A Batch timeout or container kill during the pass still fails the job. Only the
  pass's own failures (METAL, file or format errors) are recorded in the block; any
  other exception, such as the SIGTERM that a Batch timeout sends, fails the run.

## Reading `metal.tbl.info`

METAL writes `metal.tbl.info` alongside the table. It has two parts:

1. A description of each column in `metal.tbl.gz`, in order: `MarkerName`,
   `Allele1`/`Allele2`, `Freq1`, `FreqSE`, `MinFreq`, `MaxFreq`, `Effect`,
   `StdErr`, `P-value`, `Direction`, the heterogeneity columns (`HetISq`,
   `HetChiSq`, `df`, `HetPVal`), and the custom variables `Ncases` and
   `Ncontrols`. These two are listed only as "custom variable 1/2"; they are the
   per-marker sums of the cohorts' `N_CAS` and `N_CON`.
2. The input files, numbered in `PROCESS` order:

```text
# Input for this meta-analysis was stored in the files:
# --> Input File 1 : work/A_fa.tsv.gz
# --> Input File 2 : work/B_fb.tsv.gz
```

Each file is `work/<dataset>_<file_id>.tsv.gz`, in dataset order. The
`Direction` column has one character per input file, in this order: `+`, `-`,
`0`, or `?` when the marker is absent from that cohort or METAL dropped the row.

The file does not record the scheme, the thresholds or genomic control. Those
are in `metal.txt` (`SCHEME STDERR`, no `GENOMICCONTROL`) and in `summary.json`.
Two of METAL's descriptions are misleading. `Allele1`/`Allele2` are described as
"the first allele ... in the first file where it occurs", but METAL actually
sorts each marker's alleles. And `Effect` and `Freq1` refer to `Allele1`, not to
the cohorts' effect allele. `metal_freq.tbl.info` lists only the cohorts that
report EAF.

## Verifying the image

```bash
docker run --rm --entrypoint metal sgc-gwas-metal < /dev/null | head -5   # METAL banner
docker run --rm --entrypoint cat sgc-gwas-metal /usr/local/share/metal_commit.txt  # METAL commit
docker run --rm --entrypoint python sgc-gwas-metal \
  -c "import sgc_metal.tbl, sgc_metal.script, dataregistry.api.db; print('ok')"
```
