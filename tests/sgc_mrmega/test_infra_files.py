import hashlib
import os
import pathlib
import re
import subprocess
import sys

import yaml

from sgc_mrmega.run_mrmega import GIT_SHA_FILE

ROOT = pathlib.Path(__file__).resolve().parents[2]
PACKAGE = ROOT / "sgc_mrmega"
MRMEGA_ZIP_SHA256 = "e91eb5bdba0a398619e6cd98c351ea72d94e09d6f5a1d25bb7da8a66da938ffe"
QA = "arn:aws:s3:::dig-data-registry-qa/sgc"


def _stack():
    text = (PACKAGE / "sgc_gwas_mrmega.yml").read_text()
    return text, yaml.safe_load(re.sub(r"!(Sub|GetAtt|Ref)\s", "", text))


def test_stack_shape():
    text, t = _stack()
    p = t["Parameters"]
    jd = t["Resources"]["MrMegaJobDefinition"]["Properties"]
    cp = jd["ContainerProperties"]
    assert jd["JobDefinitionName"] == "sgc-gwas-mrmega-job" and jd["RetryStrategy"]["Attempts"] == 1
    assert jd["PropagateTags"] is True and jd["PlatformCapabilities"] == ["FARGATE"]
    assert cp["Command"] == ["--manifest", "Ref::manifest", "--out-prefix", "Ref::out-prefix"]
    assert (p["VCpus"]["Default"], p["MemoryMiB"]["Default"], p["EphemeralGiB"]["Default"],
            p["TimeoutSeconds"]["Default"]) == ("16", "122880", 150, 43200)
    assert (p["VCpus"]["Type"], p["MemoryMiB"]["Type"], p["EphemeralGiB"]["Type"], p["TimeoutSeconds"]["Type"]) \
        == ("String", "String", "Number", "Number")
    assert set(p) == {"VCpus", "MemoryMiB", "EphemeralGiB", "TimeoutSeconds"}
    # the sizing comes from the parameters, so right-sizing is a stack update
    assert {r["Type"]: r["Value"] for r in cp["ResourceRequirements"]} == {"VCPU": "VCpus", "MEMORY": "MemoryMiB"}
    assert cp["EphemeralStorage"]["SizeInGiB"] == "EphemeralGiB"
    assert jd["Timeout"]["AttemptDurationSeconds"] == "TimeoutSeconds"
    assert cp["NetworkConfiguration"]["AssignPublicIp"] == "ENABLED"
    assert cp["FargatePlatformConfiguration"]["PlatformVersion"] == "LATEST"
    assert cp["JobRoleArn"] == cp["ExecutionRoleArn"] == "MrMegaJobRole.Arn"
    assert cp["Image"].endswith(".amazonaws.com/sgc-gwas-mrmega-repo")
    assert {e["Name"]: e["Value"] for e in cp["Environment"]} == {"AWS_DEFAULT_REGION": "us-east-1"}
    log = cp["LogConfiguration"]["Options"]
    assert log["awslogs-group"] == "/aws/batch/sgc-gwas-mrmega" and log["awslogs-stream-prefix"] == "mrmega"
    # a QA-only stack that adds no compute environment or queue: jobs use the existing queue
    assert set(t["Resources"]) == {"MrMegaEcrRepository", "MrMegaLogGroup", "MrMegaJobRole", "MrMegaJobDefinition"}
    assert t["Resources"]["MrMegaEcrRepository"]["Properties"]["RepositoryName"] == "sgc-gwas-mrmega-repo"
    group = t["Resources"]["MrMegaLogGroup"]["Properties"]
    assert (group["LogGroupName"], group["RetentionInDays"]) == ("/aws/batch/sgc-gwas-mrmega", 30)
    assert "QA-only" in text.split("Resources:")[0]      # the header says so


def test_role_is_qa_only():
    text, t = _stack()
    role = t["Resources"]["MrMegaJobRole"]["Properties"]
    assert role["AssumeRolePolicyDocument"]["Statement"][0]["Principal"]["Service"] == ["ecs-tasks.amazonaws.com"]
    statements = [s for policy in role["Policies"] for s in policy["PolicyDocument"]["Statement"]]
    s3 = {tuple(s["Action"]): s["Resource"] for s in statements if s["Action"][0].startswith("s3:")}
    # read: the munged inputs and the test prefix; write: the test prefix only
    assert s3 == {("s3:GetObject",): [f"{QA}/munge/*", f"{QA}/mrmega-test/*"],
                  ("s3:PutObject", "s3:DeleteObject", "s3:AbortMultipartUpload"): [f"{QA}/mrmega-test/*"]}
    for action, resources in s3.items():
        assert all(r.startswith("arn:aws:s3:::dig-data-registry-qa/sgc/") for r in resources)
        if action != ("s3:GetObject",):
            assert all(r.endswith("/sgc/mrmega-test/*") for r in resources)
    other = [s for s in statements if not s["Action"][0].startswith("s3:")]
    assert len(other) == 1 and all(a.startswith(("ecr:", "logs:")) for a in other[0]["Action"])
    assert "secretsmanager" not in text and "arn:aws:s3:::dig-data-registry/" not in text


def test_dockerfile():
    d = (PACKAGE / "Dockerfile").read_text()
    assert re.findall(r"^FROM (\S+)", d, re.M) == ["debian:bookworm-slim", "python:3.12-slim-bookworm"]
    assert "MR-MEGA_v0.2.zip" in d and MRMEGA_ZIP_SHA256 in d
    assert "sha256sum -c" in d and "r-base-core" in d and "pigz" in d and GIT_SHA_FILE in d
    assert 'ENTRYPOINT["python","-m","sgc_mrmega.run_mrmega"]' in d.replace(" ", "")
    assert not re.search(r"^COPY (dataregistry|sgc_ma|sgc_munge)\b", d, re.M)
    # the package is the only thing copied from the repo (the other COPY is from the builder stage)
    assert re.findall(r"^COPY (?!--from)(\S+)", d, re.M) == ["sgc_mrmega/requirements.txt", "sgc_mrmega"]
    assert "COPY --from=builder /mrmega/MR-MEGA /usr/local/bin/MR-MEGA" in d


def test_requirements():
    lines = (PACKAGE / "requirements.txt").read_text().split()
    assert lines == ["boto3>=1.29.0", "click>=8.1.0"]


def test_readme_provenance_matches_the_files():
    readme = (PACKAGE / "README.md").read_text()
    fixp = hashlib.sha256((PACKAGE / "fixP.r").read_bytes()).hexdigest()
    assert MRMEGA_ZIP_SHA256 in readme and fixp in readme
    assert "https://tools.gi.ut.ee/tools/MR-MEGA_v0.2.zip" in readme and "https://tools.gi.ut.ee/tools/fixP.r" in readme


GUARD = 'test -z "$(git status --porcelain -- sgc_mrmega)" || { echo "commit sgc_mrmega/ first"; false; }'


def _section(readme, heading):
    """The text under a `### heading` (or `## heading`), up to the next heading."""
    return re.search(rf"^#{{2,3}} {re.escape(heading)}\n(.*?)(?=^#{{2,3}} |\Z)", readme, re.M | re.S).group(1)


def test_readme_builds_only_from_a_clean_package():
    # the image records HEAD's sha, so an uncommitted edit would pass for the committed code
    readme = (PACKAGE / "README.md").read_text()
    builds = [m.start() for m in re.finditer(r"docker build", readme)]
    guards = [m.start() for m in re.finditer(re.escape(GUARD), readme)]
    assert len(builds) == 1 and len(guards) == 1 and guards[0] < builds[0]
    build_block = _section(readme, "Build and push the image")
    assert build_block.index(GUARD) < build_block.index("SHA=$(git rev-parse HEAD)") < build_block.index("docker build")


def test_readme_smoke_run_checks_that_the_image_matches_the_manifest():
    smoke = _section((PACKAGE / "README.md").read_text(), "Smoke run")
    assert "git_sha_image" in smoke and "git_sha_manifest" in smoke and "SUCCEEDED" in smoke


def test_readme_oom_text_matches_what_the_worker_reports():
    from sgc_mrmega.mrmega import ToolError
    from sgc_mrmega.run_mrmega import _error_text
    monitor = _section((PACKAGE / "README.md").read_text(), "Monitor")
    suffix = _error_text(ToolError("x", {"exit_code": -9})).removeprefix("x").strip()    # as the worker words it
    assert suffix == "(killed by signal 9 — likely out of memory)" and suffix in monitor
    assert "failed_step" in monitor and "exit code 1" in monitor and "exit code 137" in monitor
    assert "worker itself" in monitor and "report" in monitor and "not retry" in monitor


def test_readme_fixp_check_is_a_guide_not_a_hard_rule():
    download = _section((PACKAGE / "README.md").read_text(), "Download")
    assert "max_rel_diff_raw_p_gt_1e-12" in download and "1e-4" in download and "guide" in download
    assert "2.4e-5" in download and "n_values_changed" in download and "expected" in download


def test_worker_import_graph_is_light():
    # the image has stdlib + boto3 + click only
    code = ("import sys, sgc_mrmega.run_mrmega; "
            "bad = {m.split('.')[0] for m in sys.modules} "
            "& {'sqlalchemy','pandas','dataregistry','sgc_ma','sgc_munge','numpy','scipy','yaml'}; "
            "assert not bad, bad")
    assert subprocess.run([sys.executable, "-c", code], cwd=ROOT, env={**os.environ, "PYTHONPATH": str(ROOT)}).returncode == 0
