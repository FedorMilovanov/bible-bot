import json
from pathlib import Path

import pytest

from questions.chapter5 import adversarial_review_v2 as second
from questions.chapter5 import review_contract_v2 as first

from questions.chapter5.adversarial_review_v2 import (
    ADVERSARIAL_REVIEW_RECORDS,
    FIRST_GREEN_HEAD,
    SECOND_PASS_FINDING_COUNT,
    SECOND_PASS_MATRIX,
    SECOND_PASS_RESOLVED_FINDINGS,
    validate_second_pass,
)
from questions.chapter5.review_contract_v2 import PROTOTYPE_AUDIT_RECORDS


def test_second_adversarial_readback_is_72_of_72_and_anchored_after_first_green():
    validate_second_pass()
    assert FIRST_GREEN_HEAD == "54a8d2d69209b4e900a7ed6e1134365cc9b9b4f8"
    assert len(ADVERSARIAL_REVIEW_RECORDS) == 72
    assert SECOND_PASS_FINDING_COUNT == 0
    assert len(SECOND_PASS_MATRIX) == 11
    assert set(SECOND_PASS_RESOLVED_FINDINGS) == {"w3q_095", "w3q_127"}
    assert all(record["finding_count"] == 0 for record in ADVERSARIAL_REVIEW_RECORDS.values())
    for candidate_id, finding in SECOND_PASS_RESOLVED_FINDINGS.items():
        assert finding
        assert ADVERSARIAL_REVIEW_RECORDS[candidate_id]["resolved_finding"] == finding


def test_materialized_prototype_audit_matches_runtime_contract():
    path = Path(__file__).resolve().parents[1] / "data" / "chapter5-prototype-audit-v2.json"
    payload = json.loads(path.read_text(encoding="utf-8"))
    records = {record["prototypeId"]: record for record in payload["records"]}
    assert payload["prototypeCount"] == 32
    assert len(records) == 32
    assert set(records) == set(PROTOTYPE_AUDIT_RECORDS)
    assert payload["publicationAuthority"] is False
    assert payload["rankingAuthority"] is False
    for prototype_id, runtime in PROTOTYPE_AUDIT_RECORDS.items():
        materialized = records[prototype_id]
        assert materialized["candidateId"] == runtime["candidate_id"]
        expected_product = (
            "INDEPENDENT_PRODUCT_REWRITE_ACCEPTED"
            if runtime["product_rewrite_requirement"] == "INDEPENDENT_PRODUCT_REWRITE_REQUIRED"
            else "PRODUCT_CARD_REVIEWED_INDEPENDENTLY"
        )
        assert materialized["productDisposition"] == expected_product
        assert materialized["disposition"] == runtime["prototype_disposition"]


# Synthetic receipts exist only in the monkeypatched test scope; they are not
# repository review evidence. Reviewing the same immutable content HEAD twice
# is allowed, but reusing the first receipt is not.
@pytest.mark.parametrize(
    ("case", "expected"),
    [
        ("valid_distinct_ref_same_head", True),
        ("missing_anchor", False),
        ("first_ref_reused", False),
        ("placeholder_ref", False),
        ("wrong_pr_ref", False),
        ("zero_head", False),
        ("malformed_head", False),
        ("receipt_ref_mismatch", False),
        ("receipt_head_mismatch", False),
        ("wrong_card_digest", False),
        ("wrong_claim_digest", False),
        ("missing_first_receipt", False),
        ("missing_second_receipt", False),
        ("wrong_status", False),
    ],
)
def test_wave3o_second_receipt_requires_distinct_bound_evidence(monkeypatch, case, expected):
    cid = "w3q_054"
    ref = "https://github.com/FedorMilovanov/bible-bot/pull/204#issuecomment-1"
    head = first.WAVE3O_FIRST_REVIEWED_HEAD
    if case == "first_ref_reused":
        ref = first.WAVE3O_FIRST_REVIEW_REF
    elif case == "placeholder_ref":
        ref = "x"
    elif case == "wrong_pr_ref":
        ref = ref.replace("/204#", "/203#")
    elif case == "zero_head":
        head = "0" * 40
    elif case == "malformed_head":
        head = "f" * 39

    receipt = {
        "card_digest": first.WAVE3O_INDEPENDENT_RECEIPTS[cid]["card_digest"],
        "claim_digest": second.claim_digest(cid),
        "independent_review_ref": ref,
        "reviewed_head": head,
        "status": "PASS_INDEPENDENT_ADVERSARIAL_READBACK",
    }
    anchor = (ref, head)
    if case == "missing_anchor":
        anchor = None
    elif case == "receipt_ref_mismatch":
        receipt["independent_review_ref"] = ref[:-1] + "2"
    elif case == "receipt_head_mismatch":
        receipt["reviewed_head"] = "a" * 40
    elif case == "wrong_card_digest":
        receipt["card_digest"] = "0" * 64
    elif case == "wrong_claim_digest":
        receipt["claim_digest"] = "0" * 64
    elif case == "missing_first_receipt":
        monkeypatch.delitem(first.WAVE3O_INDEPENDENT_RECEIPTS, cid)
    elif case == "wrong_status":
        receipt["status"] = "PENDING"

    monkeypatch.setattr(second, "WAVE3O_SECOND_REVIEW_ANCHOR", anchor)
    monkeypatch.setattr(
        second, "WAVE3O_SECOND_PASS_RECEIPTS",
        {} if case == "missing_second_receipt" else {cid: receipt},
    )
    assert second._wave3o_second_pass_admitted(cid) is expected
