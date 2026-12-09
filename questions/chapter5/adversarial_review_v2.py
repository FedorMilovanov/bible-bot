"""Second independent adversarial readback for the frozen Chapter-5 bank.

This pass began only after the first exact-head CI/Security/CodeQL green at
54a8d2d69209b4e900a7ed6e1134365cc9b9b4f8. It found two source-minimum
provenance gaps (w3q_095 and w3q_127); both were repaired in the canonical bank
and repinned before this pass was allowed to return PASS.
"""
from __future__ import annotations

import re

from .authoring_wave3o import AUTHORING_DELTA, card_digest
from .bank import CHAPTER5_STAGING_QUESTIONS
from .review_contract_v2 import (
    CHAPTER5_CANDIDATE_IDS,
    PRODUCT_REVIEW_RECORDS,
    WAVE3O_FIRST_REVIEW_REF,
    claim_digest,
    wave3o_review_admitted,
)

FIRST_GREEN_HEAD = "54a8d2d69209b4e900a7ed6e1134365cc9b9b4f8"
SECOND_PASS_RESOLVED_FINDINGS = {
    "w3q_095": "Research minimum source set required morphgnt_1peter in addition to sblgnt.",
    "w3q_127": "Research minimum source set required morphgnt_1peter alongside sblgnt and the secondary apparatus.",
}
SECOND_PASS_FINDING_COUNT = 0
# The six changed cards need a new independent readback against their exact
# content. The historical FIRST_GREEN_HEAD applies only to unchanged cards;
# the new release CI receipt is checked on the actual PR outside this module.
# Pin the actual independently verified PR receipt URL and reviewed commit as
# a pair when that review exists. A syntactically valid URL is not evidence
# that a distinct reviewer actually performed the review.
WAVE3O_SECOND_REVIEW_ANCHOR: tuple[str, str] | None = None
WAVE3O_SECOND_PASS_RECEIPTS: dict[str, dict[str, str]] = {}
_REVIEW_REF = re.compile(
    r"https://github\.com/FedorMilovanov/bible-bot/pull/204"
    r"#(?:issuecomment|pullrequestreview)-[1-9][0-9]*"
)
_REVIEW_HEAD = re.compile(r"[0-9a-f]{40}")
_CARDS = {card["research_candidate_id"]: card for card in CHAPTER5_STAGING_QUESTIONS}


def _wave3o_second_pass_admitted(candidate_id: str) -> bool:
    if candidate_id not in AUTHORING_DELTA:
        return True
    receipt = WAVE3O_SECOND_PASS_RECEIPTS.get(candidate_id, {})
    anchor = WAVE3O_SECOND_REVIEW_ANCHOR
    if anchor is None:
        return False
    ref, head = anchor
    return (
        isinstance(ref, str)
        and _REVIEW_REF.fullmatch(ref) is not None
        and ref != WAVE3O_FIRST_REVIEW_REF
        and isinstance(head, str)
        and _REVIEW_HEAD.fullmatch(head) is not None
        and head != "0" * 40
        and receipt.get("independent_review_ref") == ref
        and receipt.get("reviewed_head") == head
        and wave3o_review_admitted(_CARDS[candidate_id])
        and receipt.get("card_digest") == card_digest(_CARDS[candidate_id])
        and receipt.get("claim_digest") == claim_digest(candidate_id)
        and receipt.get("status") == "PASS_INDEPENDENT_ADVERSARIAL_READBACK"
    )
SECOND_PASS_MATRIX = (
    "question_matches_claim",
    "keyed_answer_evidence_bounded",
    "distractors_do_not_teach_false_authority",
    "no_fake_consensus",
    "no_universal_manuscript_claim_on_authoritative_surface",
    "project_application_visibly_labelled",
    "no_history_inference_from_toponym_or_text_form",
    "textual_unit_scope_preserved",
    "named_witness_not_promoted_to_original_text",
    "ecm_based_route_not_promoted_to_direct_decm_readback",
    "research_minimum_source_set_preserved",
)


def _product_review_id(candidate_id: str) -> str:
    card_id = f"ch5_{candidate_id}"
    return str(PRODUCT_REVIEW_RECORDS[card_id]["product_review_id"])


def _record(candidate_id: str) -> dict:
    resolved = SECOND_PASS_RESOLVED_FINDINGS.get(candidate_id)
    admitted = _wave3o_second_pass_admitted(candidate_id)
    status = "PASS_INDEPENDENT_ADVERSARIAL_READBACK" if admitted else "PENDING_INDEPENDENT_ADVERSARIAL_READBACK"
    return {
        "adversarial_review_id": f"ch5-adversarial-review-v2-{candidate_id}",
        "candidate_id": candidate_id,
        "product_review_id": _product_review_id(candidate_id),
        "claim_digest": claim_digest(candidate_id),
        "first_green_head": None if candidate_id in AUTHORING_DELTA else FIRST_GREEN_HEAD,
        "reviewed_head": (WAVE3O_SECOND_PASS_RECEIPTS.get(candidate_id, {}).get("reviewed_head")
                          if candidate_id in AUTHORING_DELTA else FIRST_GREEN_HEAD),
        "independent_review_ref": (
            WAVE3O_SECOND_PASS_RECEIPTS.get(candidate_id, {}).get("independent_review_ref")
            if candidate_id in AUTHORING_DELTA else None
        ),
        "status": status,
        "checks": {check: "PASS" if admitted else "PENDING" for check in SECOND_PASS_MATRIX},
        "resolved_finding": resolved,
        "finding_count": 0,
    }


ADVERSARIAL_REVIEW_RECORDS = {
    candidate_id: _record(candidate_id) for candidate_id in CHAPTER5_CANDIDATE_IDS
}


def validate_second_pass() -> None:
    if len(ADVERSARIAL_REVIEW_RECORDS) != 72:
        raise ValueError("Chapter-5 second adversarial review must contain exactly 72 records")
    if set(SECOND_PASS_RESOLVED_FINDINGS) != {"w3q_095", "w3q_127"}:
        raise ValueError("Chapter-5 second-pass resolved-finding ledger drift")
    if SECOND_PASS_FINDING_COUNT != 0:
        raise ValueError("Chapter-5 second adversarial review has unresolved findings")
    for candidate_id in CHAPTER5_CANDIDATE_IDS:
        record = ADVERSARIAL_REVIEW_RECORDS.get(candidate_id)
        if not record:
            raise ValueError(f"missing Chapter-5 second-pass record: {candidate_id}")
        if record["product_review_id"] != f"ch5-product-review-v2-{candidate_id}":
            raise ValueError("second-pass product-review linkage drift")
        if record["claim_digest"] != claim_digest(candidate_id):
            raise ValueError("second-pass claim digest drift")
        if not _wave3o_second_pass_admitted(candidate_id):
            raise ValueError(f"PENDING_INDEPENDENT_ADVERSARIAL_READBACK: {candidate_id}")
        if candidate_id in AUTHORING_DELTA:
            if (record["independent_review_ref"], record["reviewed_head"]) != WAVE3O_SECOND_REVIEW_ANCHOR:
                raise ValueError("Wave 3o second-pass review anchor drift")
        elif record["first_green_head"] != FIRST_GREEN_HEAD:
            raise ValueError("second-pass first-green anchor drift")
        if record["status"] != "PASS_INDEPENDENT_ADVERSARIAL_READBACK":
            raise ValueError("second-pass status is not PASS")
        if set(record["checks"]) != set(SECOND_PASS_MATRIX):
            raise ValueError("second-pass adversarial matrix drift")
        if any(value != "PASS" for value in record["checks"].values()):
            raise ValueError("second-pass adversarial matrix contains a failure")
        if record["resolved_finding"] != SECOND_PASS_RESOLVED_FINDINGS.get(candidate_id):
            raise ValueError("second-pass resolved-finding linkage drift")
        if record["finding_count"] != 0:
            raise ValueError("second-pass record contains unresolved findings")


__all__ = [
    "ADVERSARIAL_REVIEW_RECORDS",
    "FIRST_GREEN_HEAD",
    "SECOND_PASS_FINDING_COUNT",
    "SECOND_PASS_MATRIX",
    "SECOND_PASS_RESOLVED_FINDINGS",
    "validate_second_pass",
]
