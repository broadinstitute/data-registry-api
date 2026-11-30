import json

import pytest

from sgc_mrmega.options import (MrMegaOptions, OptionsError, build_command, filter_columns, options_to_dict,
                                parse_options)


def test_defaults():
    assert parse_options({}) == MrMegaOptions(pc=3, input_mode="qt", gc=False, gco=False,
                                              threshold=None, filters=(), min_files=6)


def test_min_files_follows_pc():
    assert parse_options({"pc": 4}).min_files == 7
    assert parse_options({"pc": 2}).min_files == 6


def test_min_files_below_pc_floor():
    with pytest.raises(OptionsError, match="min_files"):
        parse_options({"pc": 4, "min_files": 6})
    assert parse_options({"pc": 4, "min_files": 7}).min_files == 7
    for bad in (True, "7", 7.0):
        with pytest.raises(OptionsError, match="min_files"):
            parse_options({"min_files": bad})


def test_pc_must_be_positive_int():
    for bad in (0, -1, True, "3", 3.0):
        with pytest.raises(OptionsError, match="pc"):
            parse_options({"pc": bad})


def test_unknown_key_rejected():
    with pytest.raises(OptionsError, match="name_marker"):
        parse_options({"name_marker": "X"})


def test_input_mode_must_be_known():
    for bad in ("logit", "QT", None):
        with pytest.raises(OptionsError, match="input_mode"):
            parse_options({"input_mode": bad})


def test_gc_flags_must_be_bool():
    for key in ("gc", "gco"):
        for bad in (1, "true", None):
            with pytest.raises(OptionsError, match=key):
                parse_options({key: bad})
        assert getattr(parse_options({key: True}), key) is True


def test_threshold_bounds():
    for bad in (0, 1.5, -0.1, True, "0.05", float("nan")):
        with pytest.raises(OptionsError, match="threshold"):
            parse_options({"threshold": bad})
    assert parse_options({"threshold": 0.05}).threshold == 0.05
    assert parse_options({"threshold": 1}).threshold == 1.0
    assert parse_options({"threshold": None}).threshold is None


def test_filter_normalised():
    assert parse_options({"filters": ["info > 0.4"]}).filters == ("INFO>0.4",)
    assert parse_options({"filters": [" n >= 1e3", "EAF<=.5", "se != -0.1"]}).filters == \
        ("N>=1e3", "EAF<=.5", "SE!=-0.1")
    assert parse_options({"filters": ("info>0.4",)}).filters == ("INFO>0.4",)


def test_filter_bad_syntax():
    for bad in ("INFO ~ 3", "INFO>abc", "INFO>", ">0.4", "INFO>0.4 EAF>0.1", "INFO=0.4", 5):
        with pytest.raises(OptionsError, match="filter"):
            parse_options({"filters": [bad]})
    with pytest.raises(OptionsError, match="filters"):
        parse_options({"filters": "INFO>0.4"})


def test_filter_column_must_exist_for_mode():
    assert filter_columns("qt") == ("EAF", "N", "CHROMOSOME", "POSITION", "INFO", "BETA", "SE")
    assert filter_columns("or") == ("EAF", "N", "CHROMOSOME", "POSITION", "INFO", "OR", "OR_95L", "OR_95U")
    for raw in ({"input_mode": "or", "filters": ["BETA>0"]}, {"input_mode": "qt", "filters": ["OR>1"]},
                {"filters": ["MARKERNAME>1"]}, {"filters": ["EA>1"]}, {"filters": ["NEA>1"]}):
        with pytest.raises(OptionsError, match="filter"):
            parse_options(raw)
    assert parse_options({"input_mode": "or", "filters": ["or>1"]}).filters == ("OR>1",)


def test_build_command_default():
    assert build_command(parse_options({}), "MR-MEGA", "mrmega.in", "mrmega") == \
        ["MR-MEGA", "-i", "mrmega.in", "-o", "mrmega", "--pc", "3", "--qt"]


def test_build_command_all_options():
    o = parse_options({"pc": 4, "input_mode": "or", "gc": True, "gco": True, "threshold": 0.01,
                       "filters": ["INFO>0.4"]})
    assert build_command(o, "MR-MEGA", "mrmega.in", "mrmega") == \
        ["MR-MEGA", "-i", "mrmega.in", "-o", "mrmega", "--pc", "4", "--gc", "--gco", "-t", "0.01", "-f", "INFO>0.4"]
    two = parse_options({"filters": ["INFO>0.4", "EAF>0.01"]})
    assert build_command(two, "m", "i", "o")[-4:] == ["-f", "INFO>0.4", "-f", "EAF>0.01"]


def test_round_trip():
    o = parse_options({"pc": 4, "input_mode": "or", "gc": True, "threshold": 0.01, "filters": ["INFO>0.4"],
                       "min_files": 8})
    d = options_to_dict(o)
    assert d["filters"] == ["INFO>0.4"]
    assert parse_options(json.loads(json.dumps(d))) == o
    assert parse_options(options_to_dict(parse_options({}))) == parse_options({})
