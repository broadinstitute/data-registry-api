"""The allowlisted MR-MEGA options, as data, and the command line built from them."""
import re
from dataclasses import dataclass

from sgc_mrmega.convert import output_columns

ALLOWED_KEYS = ("pc", "input_mode", "gc", "gco", "threshold", "filters", "min_files")
_NOT_FILTERABLE = ("MARKERNAME", "EA", "NEA")
_FILTER = re.compile(r"^\s*([A-Za-z0-9_]+)\s*(>=|<=|==|!=|>|<)\s*([-+]?(\d+\.?\d*|\.\d+)([eE][-+]?\d+)?)\s*$")


class OptionsError(ValueError):
    pass


@dataclass(frozen=True)
class MrMegaOptions:
    pc: int
    input_mode: str
    gc: bool
    gco: bool
    threshold: float | None
    filters: tuple[str, ...]
    min_files: int


def filter_columns(input_mode: str) -> tuple[str, ...]:
    """The columns MR-MEGA can filter on for input_mode: every output column but the marker and alleles."""
    return tuple(c for c in output_columns(input_mode) if c not in _NOT_FILTERABLE)


def _is_int(value) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _bool(raw: dict, key: str) -> bool:
    value = raw.get(key, False)
    if not isinstance(value, bool):
        raise OptionsError(f"{key} must be true or false, got {value!r}")
    return value


def _threshold(value) -> float | None:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not 0 < value <= 1:
        raise OptionsError(f"threshold must be a number in (0, 1], got {value!r}")
    return float(value)


def _filter(text, input_mode: str) -> str:
    match = _FILTER.match(text) if isinstance(text, str) else None
    if match is None:
        raise OptionsError(f"filter {text!r} must look like INFO>0.4 (column, one of >= <= == != > <, number)")
    column, op, value = match.group(1).upper(), match.group(2), match.group(3)
    if column not in filter_columns(input_mode):
        raise OptionsError(f"filter column {column} is not one of {', '.join(filter_columns(input_mode))} "
                           f"for input_mode {input_mode!r}")
    return f"{column}{op}{value}"


def parse_options(raw: dict) -> MrMegaOptions:
    """Validate raw operator options against the allowlist, filling in defaults."""
    unknown = sorted(set(raw) - set(ALLOWED_KEYS))
    if unknown:
        raise OptionsError(f"unknown option(s) {', '.join(unknown)}; allowed: {', '.join(ALLOWED_KEYS)}")
    pc = raw.get("pc", 3)
    if not _is_int(pc) or pc < 1:
        raise OptionsError(f"pc must be a positive integer, got {pc!r}")
    input_mode = raw.get("input_mode", "qt")
    if input_mode not in ("qt", "or"):
        raise OptionsError(f"input_mode must be 'qt' or 'or', got {input_mode!r}")
    filters = raw.get("filters", ())
    if not isinstance(filters, (list, tuple)):
        raise OptionsError(f"filters must be a list of strings, got {filters!r}")
    floor = max(6, pc + 3)
    min_files = raw.get("min_files", floor)
    if not _is_int(min_files) or min_files < floor:
        raise OptionsError(f"min_files must be an integer >= {floor} (max(6, pc + 3)), got {min_files!r}")
    return MrMegaOptions(pc=pc, input_mode=input_mode, gc=_bool(raw, "gc"), gco=_bool(raw, "gco"),
                         threshold=_threshold(raw.get("threshold")),
                         filters=tuple(_filter(f, input_mode) for f in filters), min_files=min_files)


def options_to_dict(opts: MrMegaOptions) -> dict:
    """The options as a JSON-safe dict that parse_options accepts."""
    return {"pc": opts.pc, "input_mode": opts.input_mode, "gc": opts.gc, "gco": opts.gco,
            "threshold": opts.threshold, "filters": list(opts.filters), "min_files": opts.min_files}


def build_command(opts: MrMegaOptions, binary: str, filelist: str, out_root: str) -> list[str]:
    """The MR-MEGA argv; each filter is a single token and no shell is involved."""
    command = [binary, "-i", filelist, "-o", out_root, "--pc", str(opts.pc)]
    if opts.input_mode == "qt":
        command.append("--qt")
    if opts.gc:
        command.append("--gc")
    if opts.gco:
        command.append("--gco")
    if opts.threshold is not None:
        command += ["-t", repr(opts.threshold)]
    for f in opts.filters:
        command += ["-f", f]
    return command
