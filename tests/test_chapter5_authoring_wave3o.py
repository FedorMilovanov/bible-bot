"""Regression tests for the explicit Wave 3o authoring boundary."""
from copy import deepcopy
import json
import lzma
from pathlib import Path
import runpy

import pytest

ROOT = Path(__file__).resolve().parents[1]
RAW = runpy.run_path(str(ROOT / "questions/chapter5/bank_raw.py"))["CHAPTER5_STAGING_QUESTIONS"]
DELTA = runpy.run_path(str(ROOT / "questions/chapter5/authoring_wave3o.py"))
APPLY = DELTA["apply_authoring_delta"]
TARGETS = DELTA["AUTHORING_DELTA"]
CLAIMS = {
    cid: {"effective_claim_digest": row[1], "source_ids": row[2]}
    for cid, row in TARGETS.items()
}


def test_only_six_authoring_cards_change_and_historical_raw_is_untouched():
    before = deepcopy(RAW)
    revised = APPLY(RAW, CLAIMS)
    assert RAW == before
    assert len(revised) == len(before) == 72
    changed = {
        old["research_candidate_id"] for old, new in zip(before, revised, strict=True)
        if old != new
    }
    assert changed == set(TARGETS)
    for old, new in zip(before, revised, strict=True):
        assert old["id"] == new["id"]
        assert old["correct"] == new["correct"]
        assert new["competitive"] is False
        for field in ("claim_type", "confidence", "position", "verse", "topic"):
            assert old[field] == new[field]
        for index, option in enumerate(old["options"]):
            if index != old["correct"]:
                assert new["options"][index] == option


@pytest.mark.parametrize("kind", ["raw", "claim", "sources", "missing", "duplicate"])
def test_authoring_delta_rejects_unreviewed_scope(kind):
    cards = deepcopy(RAW)
    claims = deepcopy(CLAIMS)
    target = next(card for card in cards if card["research_candidate_id"] == "w3q_054")
    if kind == "raw":
        target["explanation"] += " changed"
    elif kind == "claim":
        claims["w3q_054"]["effective_claim_digest"] = "0" * 64
    elif kind == "sources":
        claims["w3q_054"]["source_ids"] = ("sblgnt",)
    elif kind == "missing":
        cards.remove(target)
    else:
        cards.append(deepcopy(target))
    with pytest.raises(ValueError):
        APPLY(cards, claims)


def test_exact_vendored_wave3o_projection():
    payload = json.loads(lzma.decompress(
        (ROOT / "data/1peter-research-handoff-v2.json.xz").read_bytes()
    ))
    claims = {r["candidate_id"]: r for r in payload["claims"]}
    assert len(claims) == 144
    assert sum(len(row["source_ids"]) for row in claims.values()) == 295
    assert payload["research_authority_sha"] == "7045a31cb0eb420b89757536edd3653a865e2335"
    cards = APPLY(RAW, claims)
    ledger = json.loads((ROOT / "data/chapter5-release-audit.json").read_text(
        encoding="utf-8"
    ))["wave3oCandidate"]
    actual = {
        card["research_candidate_id"]: DELTA["card_digest"](card)
        for card in cards if card["research_candidate_id"] in TARGETS
    }
    assert actual == ledger["candidateCardDigests"]
