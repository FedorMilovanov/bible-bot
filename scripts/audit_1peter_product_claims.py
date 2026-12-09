#!/usr/bin/env python3
"""Diagnose Chapter 4/5 product mappings against final Research authority.

This tool intentionally avoids importing ``questions``. The root package is a
production fail-closed boundary. Chapter-5 diagnostics read the exact Agent-3 raw
bank plus the explicit preimage-bound Wave 3o authoring delta and verify that
the release projection only removes redundant source identities. Independent
product review is a separate release gate; this audit does not confer it.
"""
from __future__ import annotations

import argparse
import ast
import json
import lzma
import re
import runpy
from pathlib import Path

_CONF = {"contested": 0, "medium": 1, "high": 2}
_WORD = re.compile(r"\w+", re.UNICODE)
ROOT = Path(__file__).resolve().parents[1]


def _tokens(value: object) -> set[str]:
    return {
        match.group(0).casefold()
        for match in _WORD.finditer(str(value))
        if len(match.group(0)) > 2
    }


def _surface(card: dict) -> str:
    correct = int(card["correct"])
    return " ".join(
        (str(card["question"]), str(card["options"][correct]), str(card["explanation"]))
    )


def _candidate_surface(row: dict) -> str:
    return " ".join(
        (str(row.get("short_claim", "")), str(row.get("product_safe_phrasing", "")))
    )


def _similarity(a: str, b: str) -> float:
    left, right = _tokens(a), _tokens(b)
    if not left or not right:
        return 0.0
    return len(left & right) / len(left | right)


def _card_snapshot(card: dict) -> dict:
    correct = int(card["correct"])
    return {
        "verse": card.get("verse"),
        "topic": card.get("topic"),
        "question": card.get("question"),
        "keyed_answer": card["options"][correct],
        "explanation": card.get("explanation"),
        "claim_type": card.get("claim_type"),
        "confidence": card.get("confidence"),
        "position": card.get("position"),
        "sources": list(card.get("sources", ())),
    }


def _candidate_snapshot(candidate_id: str, row: dict) -> dict:
    return {
        "candidate_id": candidate_id,
        "reference": row.get("reference"),
        "short_claim": row.get("short_claim"),
        "product_safe_phrasing": row.get("product_safe_phrasing"),
        "claim_type": row.get("claim_type"),
        "confidence": row.get("confidence"),
        "position": row.get("position"),
        "source_ids": list(row.get("source_ids", ())),
        "status": row.get("status"),
    }


def _canonical_rows(expanded_dir: Path, chapter: int) -> dict[str, dict]:
    payload = json.loads(
        (expanded_dir / f"chapter{chapter}-product-handoff.json").read_text(
            encoding="utf-8"
        )
    )
    return {str(row["candidate_id"]): row for row in payload["records"]}


def _vendored_claims() -> tuple[dict, dict[str, dict]]:
    raw = lzma.decompress(
        (ROOT / "data" / "1peter-research-handoff-v2.json.xz").read_bytes()
    )
    payload = json.loads(raw.decode("utf-8"))
    return payload, {str(row["candidate_id"]): row for row in payload["claims"]}


def _validate_vendored_projection(
    expanded: Path, vendored: dict[str, dict], rows: dict[str, dict]
) -> None:
    if set(vendored) != set(rows) or len(rows) != 144:
        raise SystemExit("vendored Research candidate set drift")
    edge_rows = json.loads((expanded / "claim-source-edge-ids.json").read_text(
        encoding="utf-8"
    ))["records"]
    edges = {
        (r["candidate_id"], r["source_id"]): r["claim_inspection_edge_id"]
        for r in edge_rows
    }
    if len(edges) != len(edge_rows):
        raise SystemExit("duplicate Research claim/source edge")
    prototypes: dict[str, list[dict]] = {}
    for r in json.loads((expanded / "prototype-audit.json").read_text(
        encoding="utf-8"
    ))["records"]:
        prototypes.setdefault(r["candidate_id"], []).append({
            k: r[k] for k in ("prototype_id", "classification", "prototype_disposition")
        })
    for cid, v in vendored.items():
        row = rows[cid]
        if any(v[k] != row[k] for k in (
            "effective_claim_digest", "claim_type", "confidence", "position",
            "effective_status", "source_ids",
        )):
            raise SystemExit(f"vendored Research claim metadata drift: {cid}")
        if v["competitive_candidate"] != row["effective_competitive_candidate"]:
            raise SystemExit(f"vendored Research ranking drift: {cid}")
        expected_edges = [edges[(cid, s)] for s in row["source_ids"]]
        if v["claim_inspection_edge_ids"] != expected_edges:
            raise SystemExit(f"vendored Research source-edge drift: {cid}")
        if sorted(v["prototypes"], key=lambda r: r["prototype_id"]) != sorted(
            prototypes.get(cid, []), key=lambda r: r["prototype_id"]
        ):
            raise SystemExit(f"vendored Research prototype drift: {cid}")


def _load_data_file(path: Path, variable: str) -> list[dict]:
    namespace = runpy.run_path(str(path))
    return list(namespace[variable])


def _chapter4_rows() -> dict[str, tuple]:
    source = (ROOT / "questions" / "chapter4" / "review_registry.py").read_text(
        encoding="utf-8"
    )
    tree = ast.parse(source)
    for node in tree.body:
        if isinstance(node, ast.Assign) and any(
            isinstance(target, ast.Name) and target.id == "_ROWS" for target in node.targets
        ):
            rows = ast.literal_eval(node.value)
            return {str(row[0]): tuple(row) for row in rows}
    raise RuntimeError("cannot locate Chapter-4 _ROWS literal")


def _rank(card: dict, rows: dict[str, dict]) -> list[dict]:
    surface = _surface(card)
    ranked = sorted(
        (
            (_similarity(surface, _candidate_surface(row)), candidate_id)
            for candidate_id, row in rows.items()
        ),
        reverse=True,
    )[:8]
    result: list[dict] = []
    for score, candidate_id in ranked:
        item = _candidate_snapshot(candidate_id, rows[candidate_id])
        item["score"] = round(score, 4)
        result.append(item)
    return result


def _metadata_reasons(card: dict, research: dict) -> list[str]:
    reasons: list[str] = []
    product_position = str(card.get("position"))
    if product_position != research["position"]:
        reasons.append("POSITION_DIFFERS_FROM_RESEARCH")
    product_conf = str(card.get("confidence"))
    research_conf = str(research["confidence"])
    if product_conf not in _CONF or research_conf not in _CONF:
        reasons.append("UNKNOWN_CONFIDENCE_VALUE")
    elif _CONF[product_conf] > _CONF[research_conf]:
        reasons.append("CONFIDENCE_STRONGER_THAN_RESEARCH")
    if str(card.get("claim_type")) != research["claim_type"]:
        reasons.append("CLAIM_TYPE_DIFFERS_FROM_RESEARCH")
    return reasons


def _audit_ch4(
    card: dict,
    mapping: tuple,
    vendored: dict[str, dict],
    rows: dict[str, dict],
) -> dict | None:
    claim_id = str(mapping[3])
    research = vendored.get(claim_id)
    reasons: list[str] = []
    if research is None or research["chapter"] != 4:
        reasons.append("MISSING_RESEARCH_CLAIM")
    else:
        reasons.extend(_metadata_reasons(card, research))
        declared = (str(mapping[4]), str(mapping[5]), str(mapping[6]))
        runtime = (
            str(card.get("position")),
            str(card.get("confidence")),
            str(card.get("claim_type")),
        )
        if declared != runtime:
            reasons.append("PRODUCT_REVIEW_DECLARATION_DIFFERS_FROM_CARD")
        prototype_id = str(mapping[7] or "")
        prototype_class = str(mapping[8] or "")
        if prototype_id:
            matches = [
                item
                for item in research.get("prototypes", ())
                if str(item.get("prototype_id")) == prototype_id
            ]
            if len(matches) != 1:
                reasons.append("PROTOTYPE_NOT_OWNED_BY_FINAL_CLAIM")
            elif prototype_class != str(matches[0].get("classification")):
                reasons.append("PROTOTYPE_DISPOSITION_DRIFT")
    if not reasons:
        return None
    current_row = rows.get(claim_id)
    return {
        "chapter": 4,
        "product_card_id": str(card["id"]),
        "mapped_claim_id": claim_id,
        "reasons": sorted(set(reasons)),
        "product_card": _card_snapshot(card),
        "mapped_research_claim": (
            _candidate_snapshot(claim_id, current_row) if current_row else None
        ),
        "top_semantic_candidates": _rank(card, rows),
    }


def _audit_ch5(
    card: dict,
    vendored: dict[str, dict],
    rows: dict[str, dict],
) -> tuple[dict | None, dict | None]:
    claim_id = str(card.get("research_candidate_id") or "")
    research = vendored.get(claim_id)
    reasons: list[str] = []
    narrowing: dict | None = None
    if research is None or research["chapter"] != 5:
        reasons.append("MISSING_RESEARCH_CLAIM")
    else:
        reasons.extend(_metadata_reasons(card, research))
        raw_sources = tuple(str(source_id) for source_id in card.get("sources", ()))
        canonical_sources = tuple(str(source_id) for source_id in research["source_ids"])
        missing_from_raw = sorted(set(canonical_sources) - set(raw_sources))
        if missing_from_raw:
            reasons.append("FINAL_RESEARCH_SOURCE_NOT_IN_VERSIONED_AUTHORING")
        removed = tuple(source_id for source_id in raw_sources if source_id not in canonical_sources)
        if removed:
            narrowing = {
                "candidate_id": claim_id,
                "removed_source_ids": list(removed),
                "canonical_source_ids": list(canonical_sources),
            }
    if not reasons:
        return None, narrowing
    current_row = rows.get(claim_id)
    return (
        {
            "chapter": 5,
            "product_card_id": str(card["id"]),
            "mapped_claim_id": claim_id,
            "reasons": sorted(set(reasons)),
            "product_card": _card_snapshot(card),
            "mapped_research_claim": (
                _candidate_snapshot(claim_id, current_row) if current_row else None
            ),
            "top_semantic_candidates": _rank(card, rows),
        },
        narrowing,
    )


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--expanded-research", required=True, type=Path)
    parser.add_argument("--report", required=True, type=Path)
    parser.add_argument("--fail-on-findings", action="store_true")
    args = parser.parse_args()

    expanded = args.expanded_research.resolve()
    ch4_rows = _canonical_rows(expanded, 4)
    ch5_rows = _canonical_rows(expanded, 5)
    header, vendored = _vendored_claims()
    if header.get("research_authority_sha") != "7045a31cb0eb420b89757536edd3653a865e2335":
        raise SystemExit("vendored Research authority SHA drift")
    if header.get("authority_digest_sha256") != "5b782b6139f13fc0a0d23ea57ded56dc1a310d9b497ae471cdb7d01c3a941d14":
        raise SystemExit("vendored Research authority digest drift")

    _validate_vendored_projection(expanded, vendored, {**ch4_rows, **ch5_rows})

    ch4_cards = _load_data_file(
        ROOT / "questions" / "chapter4" / "authoring.py", "CHAPTER4_STAGING_QUESTIONS"
    )
    ch5_cards = _load_data_file(
        ROOT / "questions" / "chapter5" / "bank_raw.py", "CHAPTER5_STAGING_QUESTIONS"
    )
    authoring = runpy.run_path(str(ROOT / "questions" / "chapter5" / "authoring_wave3o.py"))
    ch5_cards = authoring["apply_authoring_delta"](ch5_cards, vendored)
    ch4_mapping = _chapter4_rows()

    findings: list[dict] = []
    narrowing: list[dict] = []
    for card in ch4_cards:
        mapping = ch4_mapping.get(str(card["id"]))
        if mapping is None:
            findings.append(
                {
                    "chapter": 4,
                    "product_card_id": str(card["id"]),
                    "mapped_claim_id": "",
                    "reasons": ["MISSING_PRODUCT_REVIEW_MAPPING"],
                    "product_card": _card_snapshot(card),
                    "mapped_research_claim": None,
                    "top_semantic_candidates": _rank(card, ch4_rows),
                }
            )
            continue
        finding = _audit_ch4(card, mapping, vendored, ch4_rows)
        if finding:
            findings.append(finding)
    for card in ch5_cards:
        finding, narrowed = _audit_ch5(card, vendored, ch5_rows)
        if finding:
            findings.append(finding)
        if narrowed:
            narrowing.append(narrowed)

    summary = {
        "chapter4_staging": len(ch4_cards),
        "chapter5_staging": len(ch5_cards),
        "finding_count": len(findings),
        "source_narrowing_count": len(narrowing),
        "source_narrowing": narrowing,
        "findings": findings,
    }
    args.report.write_text(
        json.dumps(summary, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    print(
        json.dumps(
            {key: value for key, value in summary.items() if key not in {"findings", "source_narrowing"}},
            sort_keys=True,
        )
    )
    if args.fail_on_findings and findings:
        raise SystemExit(f"product/Research semantic audit has {len(findings)} findings")


if __name__ == "__main__":
    main()
