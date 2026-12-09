"""Canonical Chapter-5 release bank.

``bank_raw`` preserves the exact Agent-3 authoring output. This module performs
the explicit, preimage-bound Wave 3o authoring delta followed by a narrowing
step. The projection may never add evidence absent from the versioned authoring
input. The historical Agent-3 artifact is unchanged; independent product
review remains a separate release admission boundary.
"""
from __future__ import annotations

from ..research_handoff_v2 import CHAPTER5_RESEARCH_HANDOFF_V2
from .authoring_wave3o import apply_authoring_delta
from .bank_raw import CHAPTER5_STAGING_QUESTIONS as _AGENT3_STAGING_QUESTIONS

CHAPTER5_STAGING_QUESTIONS = apply_authoring_delta(
    _AGENT3_STAGING_QUESTIONS, CHAPTER5_RESEARCH_HANDOFF_V2
)
SOURCE_ALIGNMENT_REMOVALS: dict[str, tuple[str, ...]] = {}

for _card in CHAPTER5_STAGING_QUESTIONS:
    _candidate_id = str(_card["research_candidate_id"])
    _research = CHAPTER5_RESEARCH_HANDOFF_V2.get(_candidate_id)
    if _research is None:
        raise ValueError(f"Chapter-5 card has no final Research claim: {_candidate_id}")
    _authored_sources = tuple(str(source_id) for source_id in _card["sources"])
    _canonical_sources = tuple(str(source_id) for source_id in _research["source_ids"])
    if not set(_canonical_sources).issubset(_authored_sources):
        missing = sorted(set(_canonical_sources) - set(_authored_sources))
        raise ValueError(
            f"Chapter-5 release projection would add unreviewed evidence for "
            f"{_candidate_id}: {missing}"
        )
    _removed = tuple(
        source_id for source_id in _authored_sources if source_id not in _canonical_sources
    )
    if _removed:
        SOURCE_ALIGNMENT_REMOVALS[_candidate_id] = _removed
    _card["sources"] = list(_canonical_sources)

if len(CHAPTER5_STAGING_QUESTIONS) != 72:
    raise ValueError("Chapter-5 canonical release bank must contain exactly 72 cards")
if len({str(card["id"]) for card in CHAPTER5_STAGING_QUESTIONS}) != 72:
    raise ValueError("Chapter-5 canonical release card IDs must be unique")

__all__ = ["CHAPTER5_STAGING_QUESTIONS", "SOURCE_ALIGNMENT_REMOVALS"]
