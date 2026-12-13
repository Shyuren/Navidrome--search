import json
from pathlib import Path

from app import search_rank, search_recall, search_text

GOLD = Path(__file__).with_name("gold.json")


def vectors():
    fixed = [
        row
        for row in map(
            json.loads, Path("tests/fixtures/m2_smoke_replay.jsonl").read_text().splitlines()
        )
        if "fixed" in row["tags"]
    ]
    names = list(dict.fromkeys(row["query"] for row in fixed))
    assert len(names) == 15
    names += ["Ａ Straße  桜駅", "e\u0301 ㍿", "重慶音樂", "a" * 80, "李Ａ 樂龍" * 18, "晴"]
    forms = []
    for name in names:
        compact = search_text._simplified(name).replace(" ", "")
        forms.append(
            {
                "name": name,
                "forms": search_text.catalog_forms(name),
                "syllables": search_text.pinyin_syllables(name),
                "tri": [compact[i : i + 3] for i in range(len(compact) - 2)],
            }
        )
    return {
        "fixed": fixed,
        "forms": forms,
        "fuzzy": list(search_text.fuzzy_spellings("zhanglin")),
        "quotas": [(n, f) for n, _, f in search_recall.ROUTES.values()],
        "penalties": search_rank._VERSION_PENALTIES,
        "spans": [[2, 8], [10, 12]],
        "order": ["a", "c"],
        "folded": [["a", "b"]],
    }


def test_python_gold():
    assert json.loads(GOLD.read_text()) == json.loads(json.dumps(vectors()))


if __name__ == "__main__":
    GOLD.write_text(json.dumps(vectors(), indent=2, ensure_ascii=False) + "\n")
