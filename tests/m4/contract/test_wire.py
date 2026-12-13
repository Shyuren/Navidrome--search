import json
import re
from hashlib import sha256
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3] / "contracts/m4"


def test_vectors():
    for kind, raw, valid in json.loads((ROOT / "golden.json").read_text()):
        try:
            result = parse(kind, raw)
        except ValueError:
            assert not valid, kind
        else:
            assert valid and result == raw, kind


def test_hashes():
    rows, hashes, digest = json.loads((ROOT / "hashes.json").read_text())
    parts = []
    for raw, expected in zip(rows, hashes, strict=True):
        assert compact([validate({"$ref": "#/$defs/Doc"}, d) for d in json.loads(raw)]) == raw
        part = sha256(raw.encode()).digest()
        assert part.hex() == expected
        parts.append(part)
    assert sha256(b"".join(parts)).hexdigest() == digest


SCHEMA = json.loads((ROOT / "v1.schema.json").read_text())
DEFS = SCHEMA["$defs"]


def require(condition):
    if not condition:
        raise ValueError("invalid")


def compact(obj):
    return json.dumps(obj, ensure_ascii=False, separators=(",", ":"))


def unique(pairs):
    obj = dict(pairs)
    require(len(obj) == len(pairs))
    return obj


CREDENTIAL = re.compile(
    r"(?:^|[^a-z0-9_])(?:(?:bearer|basic)\s+\S|"
    r"(?:u|p|t|s|user|username|password|passwd|token|access_token|"
    r"authorization|cookie|api[_-]?key|secret|session|auth)\s*[:=]|enc:[a-f0-9]+)",
    re.IGNORECASE,
)


def validate(spec, x):
    if "$ref" in spec:
        kind = spec["$ref"].split("/")[-1]
        obj = validate(DEFS[kind], x)
        semantic(kind, obj)
        return obj
    if "anyOf" in spec:
        return None if x is None else validate(spec["anyOf"][0], x)
    if "enum" in spec:
        require(x in spec["enum"])
        return x
    match spec["type"]:
        case "object":
            fields = spec["properties"]
            require(type(x) is dict and set(spec["required"]) <= x.keys() <= fields.keys())
            result = {}
            for key, field in fields.items():
                if key in x:
                    value = validate(field, x[key])
                    if "default" not in field or value != field["default"]:
                        result[key] = value
            return result
        case "array":
            require(
                type(x) is list
                and spec.get("minItems", 0) <= len(x) <= spec.get("maxItems", len(x))
            )
            items = [validate(spec["items"], i) for i in x]
            if spec.get("uniqueItems"):
                require(len(items) == len(set(items)))
            return items
        case "integer":
            require(type(x) is int and spec["minimum"] <= x <= spec["maximum"])
        case "boolean":
            require(type(x) is bool)
        case "string":
            require(type(x) is str and re.fullmatch(spec["pattern"], x))
            require(spec.get("minLength", 0) <= len(x) <= spec["maxLength"])
            require(len(x.encode()) <= spec.get("x-bytes", spec["maxLength"]))
            require(not CREDENTIAL.search(x))
        case _:
            raise ValueError
    return x


def semantic(kind, x):
    match kind:
        case "Search":
            require(x["libraries"] == sorted(x["libraries"]) and "*" not in x["libraries"])
        case "Filter":
            if None not in (x["year_min"], x["year_max"]):
                require(x["year_min"] <= x["year_max"])
        case "Hit":
            lanes = {e["lane"] for e in x["evidence"]}
            for bit, lane in [(32, "work_kb"), (64, "semantic")]:
                require(bool(x["mask"] & bit) == (lane in lanes))
        case "Evidence":
            require(x["start"] < x["end"] <= 256)
            require((x["relation"] is None) == (x["related"] is None))
        case "Pair":
            require(x["kept"] != x["dropped"])
        case "Event":
            require((x["op"] == "delete") == (x["doc"] is None))
            require(all(d["key"] == x["key"] for d in x["doc"] or []))
        case "Delta":
            require(all(e["seq"] == x["from"] + i for i, e in enumerate(x["events"])))
        case "Batch":
            require(sha256(compact(x["rows"]).encode()).hexdigest() == x["sha256"])
        case "Ready":
            require(x["ready"] == (x["reason"] == "ok"))


def parse(kind, raw):
    requests = {r[3] for r in SCHEMA["x-routes"]}
    maximum = 8388608 if kind in ("Batch", "Delta") else 32768 if kind in requests else 524288
    require(len(raw.encode()) <= maximum)
    if kind == "Metrics":
        require(raw.endswith("\n"))
        for line in raw[:-1].split("\n"):
            match = re.fullmatch(
                r"[a-zA-Z_:][a-zA-Z0-9_:]*(?:\{([^{}]+)\})? "
                r"(?:NaN|[+-]Inf|[+-]?(?:[0-9]+\.?[0-9]*|\.[0-9]+)(?:[eE][+-]?[0-9]+)?)",
                line,
            )
            require(match)
            if match[1]:
                seen = set()
                for pair in match[1].split(","):
                    label, quoted = pair.split("=", 1)
                    require(label not in seen and re.fullmatch('"[a-z]+"', quoted))
                    require(quoted[1:-1] in DEFS["Metrics"]["x-labels"].get(label, []))
                    seen.add(label)
        return raw
    obj = json.loads(raw, object_pairs_hook=unique)
    return compact(validate({"$ref": "#/$defs/" + kind}, obj))


def test_body_size_boundaries():
    import pytest

    cases = json.loads((ROOT / "golden.json").read_text())
    for kind, size in json.loads((ROOT / "sizes.json").read_text()):
        raw = next(raw for k, raw, valid in cases if k == kind and valid)
        body = raw + " " * (size - len(raw.encode()))
        assert parse(kind, body) == raw
        with pytest.raises(ValueError):
            parse(kind, body + " ")


def test_extension_defaults_and_hash():
    cases = json.loads((ROOT / "golden.json").read_text())
    assert [v for _, _, v in cases[:171]].count(True) == 49
    defaults = {"works": [], "credits": [], "embedding_ref": None}
    for kind, fields in [
        ("Doc", defaults),
        ("Ready", {"kb_version": None, "embedding_model": None}),
        ("Search", {"semantic_mode": "off"}),
    ]:
        raw = next(r for k, r, valid in cases if k == kind and valid)
        assert parse(kind, compact(dict(json.loads(raw), **fields))) == raw

    expected = "85786dd68704247c5a691f244d37a28a6ee3018c009b49b4936f56cf13c09222"
    raw = next(r for k, r, valid in cases if k == "Batch" and valid and expected in r)
    batch = json.loads(raw)
    assert sha256(compact(batch["rows"]).encode()).hexdigest() == expected
    batch["rows"][0].update(defaults)
    assert parse("Batch", json.dumps(batch, sort_keys=True)) == raw
