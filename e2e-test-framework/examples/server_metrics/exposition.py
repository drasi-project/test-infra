"""Prometheus text exposition (format 0.0.4) parser.

Only what the summary step needs: metric family types from ``# TYPE`` lines and
``(name, labels, value)`` samples. Labels are a sorted tuple of ``(key, value)``
pairs so a series can be used as a dict key. Sample timestamps are ignored (the
scraper records its own time) and malformed lines are counted, not raised, so a
single odd line never loses a whole scrape.
"""

from typing import NamedTuple

_ESCAPES = {"\\": "\\", '"': '"', "n": "\n"}
_BLANK = " \t"


class Exposition(NamedTuple):
    types: dict
    samples: list
    malformed: int


def parse(text):
    types = {}
    samples = []
    malformed = 0
    for raw in text.splitlines():
        line = raw.strip()
        if not line:
            continue
        if line.startswith("#"):
            parts = line.split(None, 3)
            if len(parts) == 4 and parts[1] == "TYPE":
                types[parts[2]] = parts[3].strip()
            continue
        sample = _parse_sample(line)
        if sample is None:
            malformed += 1
        else:
            samples.append(sample)
    return Exposition(types, samples, malformed)


def family_of(name, types):
    """Return ``(family, part)`` for a histogram series, else ``(name, None)``.

    ``part`` is ``bucket``, ``sum`` or ``count``. A series is only treated as a
    histogram part when its family is declared ``histogram``, so a gauge that
    happens to end in ``_count`` keeps its own name.
    """
    for part in ("bucket", "sum", "count"):
        suffix = "_" + part
        if name.endswith(suffix):
            family = name[: -len(suffix)]
            if types.get(family) == "histogram":
                return family, part
    return name, None


def _parse_sample(line):
    end = 0
    while end < len(line) and line[end] not in "{" + _BLANK:
        end += 1
    name = line[:end]
    if not name:
        return None
    labels = ()
    if end < len(line) and line[end] == "{":
        parsed = _parse_labels(line, end + 1)
        if parsed is None:
            return None
        labels, end = parsed
    rest = line[end:].split()
    if not rest:
        return None
    try:
        value = float(rest[0])
    except ValueError:
        return None
    return name, labels, value


def _skip_blank(line, i):
    while i < len(line) and line[i] in _BLANK:
        i += 1
    return i


def _parse_labels(line, i):
    labels = []
    while True:
        i = _skip_blank(line, i)
        if i < len(line) and line[i] == "}":
            return tuple(sorted(labels)), i + 1
        eq = line.find("=", i)
        if eq < 0:
            return None
        key = line[i:eq].strip()
        i = _skip_blank(line, eq + 1)
        if not key or i >= len(line) or line[i] != '"':
            return None
        i += 1
        chars = []
        while i < len(line) and line[i] != '"':
            if line[i] == "\\" and i + 1 < len(line):
                chars.append(_ESCAPES.get(line[i + 1], "\\" + line[i + 1]))
                i += 2
            else:
                chars.append(line[i])
                i += 1
        if i >= len(line):
            return None
        labels.append((key, "".join(chars)))
        i = _skip_blank(line, i + 1)
        if i < len(line) and line[i] == ",":
            i += 1
        elif i < len(line) and line[i] == "}":
            return tuple(sorted(labels)), i + 1
        else:
            return None
