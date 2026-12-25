"""Batch exact public identifiers and English musician names against Wikidata."""

import json
import re
from collections import defaultdict
from copy import copy
from dataclasses import dataclass, field

import zhconv

from .cache import check

URL = "https://query.wikidata.org/sparql"
QUERY_BYTES = 16 * 1024
PROPERTIES = {
    "annId": "P1985",
    "myanimelist": "P4086",
    "anilist": "P8729",
    "anidb": "P5646",
    "bangumi": "P5731",
}
LABELS = """
  ?item (rdfs:label|skos:altLabel) ?name .
  FILTER(LANGMATCHES(LANG(?name),"zh") || LANG(?name) IN ("ja","en"))
"""


@dataclass
class Bridge:
    qid: int
    ids: set[str] = field(default_factory=set)
    names: set[tuple[str, str]] = field(default_factory=set)

    def add(self, row):
        for key, prefix in (("tv", "tmdb:tv"), ("movie", "tmdb:movie"), ("bg", "bangumi:subject")):
            if key in row:
                number = row[key]["value"]
                if re.fullmatch("[1-9][0-9]{0,11}", number):
                    self.ids.add(f"{prefix}:{number}")
        if "name" in row:
            locale = row["name"]["xml:lang"].lower()
            name = row["name"]["value"]
            if locale == "zh" or locale.startswith("zh-"):
                self.names.add(("zh-Hans", zhconv.convert(name, "zh-cn")))
            if re.fullmatch("zh(-[a-z]+)*|ja|en", locale):
                self.names.add((locale, name))


def _validate(data):
    check(isinstance(data, dict) and isinstance(data.get("results"), dict))
    rows = data["results"].get("bindings")
    check(isinstance(rows, list))
    for row in rows:
        check(
            isinstance(row, dict)
            and "item" in row
            and "name" in row
            and "xml:lang" in row["name"]
            and ("lookup" in row or {"prop", "external"} <= row.keys())
        )
        check(all(isinstance(cell.get("value"), str) for cell in row.values()))


class _FormClient:
    """Keep PublicRequests cache keys and retries while sending SPARQL as a form."""

    def __init__(self, client):
        self.client = client

    def request(self, method, url, *, params, json, timeout):
        return self.client.request(
            "POST",
            url,
            data={"query": params["query"]},
            headers={
                "Accept": "application/sparql-results+json",
                "User-Agent": self.client.headers.get("User-Agent", "Navidrome-Search/1.0"),
            },
            timeout=timeout,
        )


def _query(cache, query):
    if cache.client is not None:
        cache = copy(cache)
        cache.client = _FormClient(cache.client)
    data = cache.get_json(URL, _validate, params={"format": "json", "query": query})
    return data["results"]["bindings"]


def _batches(entries, limit, template):
    overhead = len(template.replace("{values}", "").encode())
    batch = {}
    size = overhead
    for key, value in entries:
        length = len(value.encode())
        check(overhead + length <= QUERY_BYTES)
        if len(batch) == limit or size + bool(batch) + length > QUERY_BYTES:
            yield batch, template.replace("{values}", " ".join(batch.values()))
            batch = {}
            size = overhead
        size += bool(batch) + length
        batch[key] = value
    if batch:
        yield batch, template.replace("{values}", " ".join(batch.values()))


def _add(items, row):
    item = row["item"]["value"].split("/")[-1]
    check(re.fullmatch("Q[1-9][0-9]{0,11}", item))
    if item not in items:
        items[item] = Bridge(int(item[1:]))
    items[item].add(row)
    return item


def _unique(matches, items):
    # Never union unrelated QIDs merely because they share a lookup key.
    return {key: items[next(iter(ids))] for key, ids in matches.items() if len(ids) == 1}


def works(cache, index):
    owners = defaultdict(set)
    for ann, entry in index.items():
        links = entry.get("linked_ids", {}) | {"annId": ann}
        for field_name, prop in PROPERTIES.items():
            value = str(links.get(field_name))
            if re.fullmatch("[1-9][0-9]{0,11}", value):
                owners[prop, value].add(int(ann))
    keys = sorted(owners)
    matches, items = defaultdict(set), {}
    entries = (((prop, number), f'(wdt:{prop} "{number}")') for prop, number in keys)
    template = f"""SELECT DISTINCT ?prop ?external ?item ?tv ?movie ?bg ?name WHERE {{
  VALUES (?prop ?external) {{ {{values}} }}
  ?item ?prop ?external .
  OPTIONAL {{ ?item wdt:P4983 ?tv }}
  OPTIONAL {{ ?item wdt:P4947 ?movie }}
  OPTIONAL {{ ?item wdt:P5731 ?bg }}
  {LABELS}
}}"""
    for batch, query in _batches(entries, 100, template):
        for row in _query(cache, query):
            key = row["prop"]["value"].split("/")[-1], row["external"]["value"]
            check(key in batch)
            item = _add(items, row)
            for ann in owners[key]:
                matches[ann].add(item)
    return _unique(matches, items)


def musicians(cache, people):
    owners = defaultdict(set)
    for pid, names in people.items():
        for name in names:
            if re.search("[a-zA-Z]", name):
                owners[name].add(pid)
    names = sorted(owners)
    matches, items = defaultdict(set), {}
    entries = ((name, json.dumps(name, ensure_ascii=False) + "@en") for name in names)
    template = f"""SELECT DISTINCT ?lookup ?item ?name WHERE {{
  VALUES ?lookup {{ {{values}} }}
  ?item (rdfs:label|skos:altLabel) ?lookup .
  VALUES ?job {{ wd:Q177220 wd:Q639669 wd:Q2405480 wd:Q36834 wd:Q753110
                 wd:Q488205 wd:Q2252262 wd:Q215380 wd:Q5741069 }}
  ?item (wdt:P106|wdt:P31) ?job .
  {LABELS}
}}"""
    for batch, query in _batches(entries, 40, template):
        for row in _query(cache, query):
            lookup = row["lookup"]["value"]
            check(lookup in batch)
            item = _add(items, row)
            if len(owners[lookup]) == 1:
                matches[next(iter(owners[lookup]))].add(item)
    return _unique(matches, items)
