"""Locked T-19 release and stop-loss document contract.

Frozen contract
---------------
``docs/m4/release.md`` and ``docs/m4/runbook.md`` are part of the T-19
deliverable and are checked statically, with no deployment and no hardware run:

* release: the exact reproducible experiment commands for
  ``scripts/m4/generate.py``, ``scripts/m4/load.py``, ``scripts/m4/ab.py`` and
  the locked verification wrapper, the four-step grey ladder (shadow 1 % and
  10 %, then traffic 1 % / 10 % / 50 % / 100 %);
* runbook: the four stop-loss red lines (authorization breach, deletion
  revival, unknown owner, generation mix) and a rollback drill checklist whose
  target is at most 3 s;
* both: the real-machine 1,000,000-song / 2,000-user / 1,800 s hardware
  pressure run is stated as a prerequisite, and local unit tests are never
  claimed to be that pass.

The documents must not carry production credentials or private operator paths.
"""

from __future__ import annotations

import re

import pytest
from bench_support import CREDENTIAL_VALUE, REPO

RELEASE = "docs/m4/release.md"
RUNBOOK = "docs/m4/runbook.md"


def document(name):
    path = REPO / name
    assert path.is_file(), f"missing M4 release document: {name}"
    return path.read_text(encoding="utf-8")


def assert_no_secrets(text, name):
    for private in ("/root/projects", "/root/.ssh", "/home/", ".pipeline/handoff/"):
        assert private not in text, f"{name} names a private operator path"
    leaked = CREDENTIAL_VALUE.findall(text)
    assert not leaked, f"{name} carries a credential-shaped value"


def test_release_and_runbook_documents_exist():
    assert document(RELEASE).strip()
    assert document(RUNBOOK).strip()


def test_release_document_holds_reproducible_experiment_commands():
    text = document(RELEASE)
    for command in (
        "scripts/m4/generate.py",
        "scripts/m4/load.py",
        "scripts/m4/ab.py",
        "scripts/m2_replay.py",
        "verify-locked.sh",
    ):
        assert command in text, command
    assert "--seed" in text and "--backends sqlite,tantivy_sidecar" in text.replace("\n", " ")
    assert "pytest" in text


def test_release_document_defines_the_grey_ladder():
    text = document(RELEASE)
    assert re.search(r"影子|shadow", text, re.IGNORECASE)
    assert re.search(r"放量|灰度|rollout|canary", text, re.IGNORECASE)
    for percent in ("1", "10", "50", "100"):
        assert re.search(rf"{percent}\s*%", text), percent
    assert re.search(r"(?:影子|shadow)[^\n]{0,60}1\s*%", text, re.IGNORECASE)
    assert re.search(r"(?:影子|shadow)[^\n]{0,60}10\s*%", text, re.IGNORECASE)
    fifty = re.search(r"50\s*%", text)
    hundred = re.search(r"100\s*%", text)
    assert fifty and hundred and fifty.start() < hundred.start()


def test_runbook_lists_four_stop_loss_red_lines():
    text = document(RUNBOOK)
    patterns = {
        "authorization": r"越权|未授权|unauthorized",
        "deletion_revival": r"删除复活|复活|undelete|resurrect",
        "unknown_owner": r"未知\s*owner|unknown\s*owner|owner\s*(?:不明|不符|未知)",
        "generation_mix": r"代次混读|跨代次|generation\s*(?:mix|混|乱)",
    }
    for name, pattern in patterns.items():
        assert re.search(pattern, text, re.IGNORECASE), name


def test_runbook_holds_a_three_second_rollback_drill():
    text = document(RUNBOOK)
    assert re.search(r"回切|rollback|切回", text, re.IGNORECASE)
    assert re.search(r"演练|drill", text, re.IGNORECASE)
    assert re.search(r"≤\s*3\s*s|3\s*秒|3\s*s\s*内", text)
    checklist = re.findall(r"(?m)^\s*[-*]\s+\S", text)
    assert len(checklist) >= 4, "rollback drill checklist is missing"


def test_documents_state_the_real_machine_prefix_as_a_gate():
    text = document(RELEASE) + "\n" + document(RUNBOOK)
    assert re.search(r"百万|1[,\s]?000[,\s]?000", text), "million-song corpus"
    assert re.search(r"2[,\s]?000|2000", text), "2,000 users"
    assert re.search(r"1[,\s]?800", text), "1,800 s window"
    assert re.search(r"前置|阻塞|上线条件|准入门槛|prerequisite|gate", text, re.IGNORECASE)


@pytest.mark.parametrize("name", [RELEASE, RUNBOOK])
def test_documents_never_equate_local_tests_with_a_real_pass(name):
    text = document(name)
    assert re.search(r"不等于|不代表|不能替代|非等价|不构成|不得宣称", text)
    overclaim = re.search(
        r"本地(?:单测|测试|验证)[^。\n]{0,24}(?:即|(?<![不非])等于|(?<!不)代表|等同于)"
        r"[^。\n]{0,16}实机",
        text,
    )
    assert overclaim is None, overclaim.group(0) if overclaim else ""


@pytest.mark.parametrize("name", [RELEASE, RUNBOOK])
def test_documents_are_free_of_private_material(name):
    assert_no_secrets(document(name), name)
