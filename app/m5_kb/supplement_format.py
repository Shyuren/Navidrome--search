"""Small, deliberately restricted YAML reader for dependency-free supplements.

Supports indented mappings/sequences, JSON flow arrays/objects, quoted or plain
strings and JSON scalars. Tags, anchors, aliases, merge keys, block scalars,
ambiguous booleans and duplicate keys are rejected. JSON is the full interchange
format; unsupported YAML must be converted explicitly, never guessed.
"""

import re

from .local_library import decode, require


def load_patch(path):
    require(path.stat().st_size <= 1024 * 1024, "patch exceeds 1 MiB")
    raw = path.read_text(encoding="utf-8")
    require(len(raw.encode()) <= 1024 * 1024, "patch exceeds 1 MiB")
    if raw.lstrip().startswith(("{", "[")):
        return decode(raw)
    lines = []
    for line in raw.splitlines():
        require("\t" not in line, "YAML tabs forbidden")
        text = line.lstrip(" ")
        if not text or text.startswith("#"):
            continue
        require(text not in ("---", "..."), "YAML document markers unsupported")
        lines.append((len(line) - len(text), text))
    require(lines and lines[0][0] == 0, "empty or indented YAML root")

    def scalar(text):
        require(text != "", "empty YAML scalar")
        if text.startswith(("[", "{")):
            return decode(text)
        if text.startswith('"'):
            value = decode(text)
            require(type(value) is str)
            return value
        if text.startswith("'"):
            require(text.endswith("'") and len(text) >= 2)
            # YAML single quotes escape themselves by doubling, never backslash.
            inner = text[1:-1]
            require("'" not in inner.replace("''", ""), "invalid YAML quote")
            return inner.replace("''", "'")
        require(not text.startswith(("!", "&", "*", "|", ">", "@", "`", "%"))
                and " #" not in text and ": " not in text, "unsupported YAML syntax")
        if text in ("true", "false", "null") or re.fullmatch(r"-?(?:0|[1-9][0-9]*)", text):
            return decode(text)
        require(text.casefold() not in ("yes", "no", "on", "off", ".nan", ".inf", "~"),
                "ambiguous YAML scalar; quote it")
        return text

    def pair(text):
        match = re.fullmatch(r"([a-z_]+):(?: (.*))?", text)
        require(match is not None, "invalid YAML mapping")
        return match[1], match[2] or ""

    def block(pos, indent):
        require(pos < len(lines) and lines[pos][0] == indent, "invalid YAML indentation")
        sequence = lines[pos][1].startswith("- ") or lines[pos][1] == "-"
        result = [] if sequence else {}
        while pos < len(lines) and lines[pos][0] == indent:
            text = lines[pos][1]
            if sequence:
                require(text == "-" or text.startswith("- "), "mixed YAML container")
                rest = text[2:] if text != "-" else ""
                pos += 1
                if not rest:
                    require(pos < len(lines) and lines[pos][0] > indent)
                    value, pos = block(pos, lines[pos][0])
                elif re.match(r"[a-z_]+:(?: |$)", rest):
                    key, raw_value = pair(rest)
                    value = {}
                    if raw_value:
                        value[key] = scalar(raw_value)
                    else:
                        require(pos < len(lines) and lines[pos][0] > indent + 2)
                        value[key], pos = block(pos, lines[pos][0])
                    if pos < len(lines) and lines[pos][0] > indent:
                        require(lines[pos][0] == indent + 2)
                        more, pos = block(pos, indent + 2)
                        require(type(more) is dict and not (value.keys() & more.keys()), "duplicate YAML key")
                        value.update(more)
                else:
                    value = scalar(rest)
                result.append(value)
            else:
                key, raw_value = pair(text)
                require(key not in result, "duplicate YAML key")
                pos += 1
                if raw_value:
                    result[key] = scalar(raw_value)
                else:
                    require(pos < len(lines) and lines[pos][0] > indent, "missing YAML value")
                    result[key], pos = block(pos, lines[pos][0])
        return result, pos

    value, end = block(0, 0)
    require(end == len(lines), "invalid trailing YAML")
    return value
