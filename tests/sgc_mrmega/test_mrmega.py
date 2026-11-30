import hashlib
import shutil
from pathlib import Path

import pytest

from sgc_mrmega import mrmega
from sgc_mrmega.mrmega import (ToolError, parse_log, parse_stdout, run_fixp, run_mrmega, run_tool,
                               tool_versions)

FIXP = Path(mrmega.__file__).with_name("fixP.r")


def _fake(tmp_path, name, body):
    """An executable Python script standing in for a real tool."""
    path = tmp_path / name
    path.write_text("#!/usr/bin/env python3\n" + body)
    path.chmod(0o755)
    return str(path)


def _work_dir(tmp_path):
    work = tmp_path / "work"
    work.mkdir()
    return str(work)


def test_vendored_fixp_is_byte_identical():
    assert hashlib.sha256(FIXP.read_bytes()).hexdigest() == \
        "b90323e4ec16984e4ff25351ddf472c5b90e2886e1722df8da0c37388af6b014"


def test_run_mrmega_success_records_metrics(tmp_path):
    fake = _fake(tmp_path, "fake-mrmega", "print('Altogether 3 good markers.')\nopen('mrmega.result', 'w').write('x')\n")
    work = _work_dir(tmp_path)
    m = run_mrmega([fake, "-i", "files.txt"], work)
    assert m["cmd"] == [fake, "-i", "files.txt"]
    assert m["exit_code"] == 0 and m["elapsed_s"] >= 0 and m["peak_rss_mb"] > 0
    assert "Altogether 3 good markers." in (Path(work) / "mrmega.stdout").read_text()


def test_run_mrmega_nonzero_exit_raises_with_tail(tmp_path):
    fake = _fake(tmp_path, "fake-mrmega", "import sys\nprint('boom')\nsys.exit(1)\n")
    with pytest.raises(ToolError, match="boom") as raised:
        run_mrmega([fake], _work_dir(tmp_path))
    assert "exited 1" in str(raised.value)
    assert raised.value.metrics["exit_code"] == 1


def test_run_mrmega_error_tail_is_last_40_lines_of_stdout_and_stderr(tmp_path):
    fake = _fake(tmp_path, "fake-mrmega",
                 "import sys\n"
                 "for i in range(100):\n"
                 "    print(f'line {i}')\n"
                 "sys.stdout.flush()\n"
                 "print('on stderr', file=sys.stderr)\n"
                 "sys.exit(2)\n")
    with pytest.raises(ToolError) as raised:
        run_mrmega([fake], _work_dir(tmp_path))
    message = str(raised.value)
    assert "on stderr" in message and "line 99" in message and "line 61" in message
    assert "line 60" not in message


def test_run_mrmega_missing_result_raises(tmp_path):
    fake = _fake(tmp_path, "fake-mrmega", "print('did nothing')\n")
    with pytest.raises(ToolError, match="did nothing") as raised:
        run_mrmega([fake], _work_dir(tmp_path))
    assert raised.value.metrics["exit_code"] == 0


def test_run_tool_missing_binary_raises(tmp_path):
    work = _work_dir(tmp_path)
    with pytest.raises(ToolError, match="no-such-binary") as raised:
        run_tool([str(tmp_path / "no-such-binary")], work, str(tmp_path / "out.txt"))
    assert raised.value.metrics["exit_code"] is None


def test_run_tool_returns_nonzero_exit_instead_of_raising(tmp_path):
    fake = _fake(tmp_path, "fake", "import sys\nsys.exit(3)\n")
    m = run_tool([fake], _work_dir(tmp_path), str(tmp_path / "out.txt"))
    assert m["exit_code"] == 3


def test_parse_log():
    text = "Lambda:1.01\nLambda:0.99\nPrincipal components:\nPCs PC0 PC1 PC2\ninputs/a.tsv 0.1 -0.2 0.3\ninputs/b.tsv -0.1 0.2 -0.3\n\n"
    assert parse_log(text) == {"pcs": {"inputs/a.tsv": [0.1, -0.2, 0.3], "inputs/b.tsv": [-0.1, 0.2, -0.3]},
                               "lambdas": [1.01, 0.99], "gco_lambda": None}


def test_parse_log_keeps_gco_lambda_apart_from_per_file_lambdas():
    text = ("Lambda:1.01\nLambda:0.99\nGCO Lambda:1.2\n"
            "Principal components:\nPCs PC0 PC1\ninputs/a.tsv 0.1 -0.2\n\n"
            "Lambda:5.0\n")
    parsed = parse_log(text)
    assert parsed["gco_lambda"] == 1.2
    assert parsed["lambdas"] == [1.01, 0.99, 5.0]
    assert parsed["pcs"] == {"inputs/a.tsv": [0.1, -0.2]}


def test_parse_log_without_the_pc_block():
    assert parse_log("Lambda:1.0\n") == {"pcs": {}, "lambdas": [1.0], "gco_lambda": None}


# The end of a real MR-MEGA v0.2 log (6 cohorts, --pc 3 --qt --gco), captured by the end-to-end test in the image.
# The cohort list and the PC block both name the input paths; the PC header has pc names, PC0..PC2.
REAL_V02_LOG = """\
Cohorts list:
inputs/EUR_DS0_f0.tsv
inputs/EAS_DS1_f1.tsv
inputs/SAS_DS2_f2.tsv
inputs/MID_DS3_f3.tsv
inputs/AFR_DS4_f4.tsv
inputs/AMR_DS5_f5.tsv
Lambda:1.02015
Lambda:1.01044
Lambda:1.003
Lambda:1.01267
Lambda:0.975718
Lambda:1.08324
Principal components:
PCs PC0 PC1 PC2
inputs/EUR_DS0_f0.tsv -0.0775693 0.0163953 -0.011758
inputs/EAS_DS1_f1.tsv 0.0145608 -0.00198201 0.0123995
inputs/SAS_DS2_f2.tsv -0.015148 -0.0203069 -0.00300872
inputs/MID_DS3_f3.tsv 0.0473736 -0.00623997 -0.018357
inputs/AFR_DS4_f4.tsv 0.0774594 0.0149432 0.00562924
inputs/AMR_DS5_f5.tsv -0.0466766 -0.00280963 0.015095

GCO Lambda:1.01789
Analysis finished.
"""


def test_parse_log_real_mrmega_v02_log():
    parsed = parse_log(REAL_V02_LOG)
    assert parsed["lambdas"] == [1.02015, 1.01044, 1.003, 1.01267, 0.975718, 1.08324]
    assert parsed["gco_lambda"] == 1.01789
    assert list(parsed["pcs"]) == [f"inputs/{n}.tsv" for n in
                                   ("EUR_DS0_f0", "EAS_DS1_f1", "SAS_DS2_f2", "MID_DS3_f3", "AFR_DS4_f4", "AMR_DS5_f5")]
    assert parsed["pcs"]["inputs/MID_DS3_f3.tsv"] == [0.0473736, -0.00623997, -0.018357]


def test_parse_stdout():
    assert parse_stdout("Altogether 812 good markers.\nSelected 640 independent variants for EAF correlation calculation\n") == \
        {"n_good_pc_markers": 812, "n_selected_pc_markers": 640}


def test_parse_stdout_absent_counts_are_none():
    assert parse_stdout("nothing useful\n") == {"n_good_pc_markers": None, "n_selected_pc_markers": None}


def test_tool_versions_takes_the_first_non_empty_line_of_either_stream(tmp_path, monkeypatch):
    mrmega_fake = _fake(tmp_path, "fake-mrmega", "print()\nprint('MR-MEGA version 0.2')\nprint('more')\n")
    r_fake = _fake(tmp_path, "fake-rscript", "import sys\nprint('R scripting front-end 4.1.2', file=sys.stderr)\n")
    monkeypatch.setattr(mrmega, "MRMEGA_BIN", mrmega_fake)
    monkeypatch.setattr(mrmega, "RSCRIPT_BIN", r_fake)
    assert tool_versions() == {"mrmega": "MR-MEGA version 0.2", "r": "R scripting front-end 4.1.2"}


def test_tool_versions_never_raises_for_missing_tools(tmp_path, monkeypatch):
    monkeypatch.setattr(mrmega, "MRMEGA_BIN", str(tmp_path / "no-such-mrmega"))
    monkeypatch.setattr(mrmega, "RSCRIPT_BIN", str(tmp_path / "no-such-rscript"))
    assert tool_versions() == {"mrmega": None, "r": None}


@pytest.mark.skipif(shutil.which("Rscript") is None, reason="Rscript not installed")
def test_run_fixp_overwrites_p_columns(tmp_path):
    from scipy.stats import chi2
    header = ["MARKERNAME", "chisq_association", "ndf_association", "P-value_association",
              "chisq_ancestry_het", "ndf_ancestry_het", "P-value_ancestry_het",
              "chisq_residual_het", "ndf_residual_het", "P-value_residual_het"]
    rows = [["1:100:A:G", 25.5, 4, 0.0, 3.2, 2, 0.0, 12.75, 3, 0.0],
            ["1:200:C:T", 0.8, 4, 0.0, 10.1, 2, 0.0, 1.5, 3, 0.0],
            ["2:300:G:T", 80.0, 4, 0.0, 0.05, 2, 0.0, 7.7, 3, 0.0]]
    work = _work_dir(tmp_path)
    (Path(work) / "mrmega.result").write_text(
        "\t".join(header) + "\n" + "".join("\t".join(map(str, r)) + "\n" for r in rows))

    m = run_fixp(work)

    assert m["exit_code"] == 0 and m["elapsed_s"] >= 0 and m["peak_rss_mb"] > 0
    lines = (Path(work) / "mrmega.result.fixedP").read_text().splitlines()
    fixed_header = lines[0].split("\t")
    assert "P.value_association" in fixed_header and "P-value_association" not in fixed_header
    for line, row in zip(lines[1:], rows):
        got = dict(zip(fixed_header, line.split("\t")))
        assert got["MARKERNAME"] == row[0]
        for kind in ("association", "ancestry_het", "residual_het"):
            expected = chi2.sf(float(got[f"chisq_{kind}"]), float(got[f"ndf_{kind}"]))
            assert float(got[f"P.value_{kind}"]) == pytest.approx(expected, rel=1e-9)


@pytest.mark.skipif(shutil.which("Rscript") is None, reason="Rscript not installed")
def test_run_fixp_missing_input_raises_with_r_error(tmp_path):
    with pytest.raises(ToolError, match="mrmega.result") as raised:
        run_fixp(_work_dir(tmp_path))
    assert raised.value.metrics["exit_code"] != 0
