# ruff: noqa: RUF001
"""Wave 3o authoring delta, bounded to the six changed Research claims.

The historical Agent-3 bank remains immutable. These are explicit product
authoring changes, not independent review receipts or ranking admission.
"""
from __future__ import annotations

import hashlib
import json
from copy import deepcopy


# candidate -> (raw card digest, new Research claim digest, exact source set)
AUTHORING_DELTA = {
    "w3q_054": (
        "ceea56a75e8da32561abe1a3e04f5f51d0e52be23d1a16af4a100f5d354a6435",
        "4d581f47f67321c4bc4bf65684969a0a8cb5252df03fc88ee78f943834bbbfb9",
        ("sblgnt", "w3_storms_1peter", "w3o_gty_1p5_1_4"),
    ),
    "w3q_063": (
        "9b34334c6de8a7133ae2e2c99882d3390240ad7ea5ffe109aefa6bd634fcd657",
        "a6e69a32f74bd6a684957a124a14dcfc7b78f4dcbd2ddb5aa37a23478d328e86",
        ("sblgnt", "w3o_piper_1p5_6_7", "w3o_welch_fearful_2016"),
    ),
    "w3q_065": (
        "7f5fa65ee4e2eb6528f21e5cdb5ad0b4bff132197f34c826f03fece493072e69",
        "038d7af84b06ac10b73153670e1888ba89a3c5ad600729edf6a983bc90189449",
        ("sblgnt", "morphgnt_1peter", "w3_byrley_adversary_2017"),
    ),
    "w3q_080": (
        "845f83f5612a47c50a805d0ff5e46df62c44c0818b3bdb7ae749a0fd738bd6e2",
        "b7c016831b895f20a20443cb3a1588b49195dd531c1cafe4562bae17dc2805b0",
        ("w3_babylon_history_map", "w3o_ellicott_1p5_13", "w3o_net_1p5_13"),
    ),
    "w3q_111": (
        "19f17f1fd400e53d742187d918bb594522fcb63db5c5b5f993e7fe2784f067da",
        "a010441e9d92dc5a20c994df56d2ef5ca205608ce3aefdee04f24404ca0b2730",
        ("sblgnt", "morphgnt_1peter", "w3_storms_1peter", "w3g_step_varapp_1p5"),
    ),
    "w3q_112": (
        "f3e49b9d729821ce09ab8781fc6d71d039d8deb98098b307e2fef39adab07b9d",
        "cffa296be79e9f97753a91912641a1ac8db6b953945296adeed055ffe056d584",
        ("sblgnt", "w3_storms_1peter", "w3o_gty_1p5_1_4"),
    ),
}

# Positive application and grammar must remain distinct. All keyed indices,
# distractors, stable IDs, classifications and ranking flags remain unchanged.
EXPLANATION_DELTA = {
    "w3q_054": (
        "Глагол κατακυριεύω означает «господствовать, подчинять своей власти». "
        "Курс применяет контраст 1 Пет. 5:2–3: руководство — это служение и "
        "личный пример, а не господство над людьми. Это не отменяет "
        "ответственности пастыря за стадо."
    ),
    "w3q_063": (
        "Основание доверия — «потому что Он заботится о вас» (αὐτῷ μέλει περὶ ὑμῶν). "
        "В пастырском применении доверие Богу совместимо с признанием тревоги, "
        "просьбой о помощи и поддержкой общины. Стих не обещает немедленного "
        "исчезновения тревоги и не служит диагнозом."
    ),
    "w3q_080": (
        "В истории толкования, в том числе у Элликотта, обсуждались Рим, "
        "месопотамский и египетский Вавилон. Примечание NET к 1 Пет. 5:13 "
        "сопоставляет Рим и Месопотамию. Наличие исторических вариантов "
        "не означает, что все три имеют одинаковый научный вес."
    ),
    "w3q_111": (
        "В SBLGNT στῆτε — аорист повелительного наклонения («стойте»); "
        "разночтение ἑστήκατε — перфект изъявительного наклонения («вы стоите»). "
        "Обе формы связаны с темой стояния в истинной Божьей благодати, "
        "но не выражают грамматически одинаковый призыв. "
        "Пастырское применение курса — держаться благодати и не оправдывать ею пассивность."
    ),
}

QUESTION_111 = (
    "[Позиция курса] Как применять 1 Пет. 5:12, различая формы στῆτε и ἑστήκατε?"
)
ANSWER_111 = (
    "Держаться истинной Божьей благодати, различая повеление «стойте» "
    "и изъявительное «вы стоите»"
)


def card_digest(card: dict) -> str:
    payload = json.dumps(card, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def apply_authoring_delta(cards, claims) -> list[dict]:
    """Apply only the exact, preimage-bound authoring delta for the new release."""
    result = deepcopy(list(cards))
    seen = set()
    for card in result:
        cid = str(card["research_candidate_id"])
        if cid not in AUTHORING_DELTA:
            continue
        if cid in seen:
            raise ValueError(f"duplicate Wave 3o authoring target: {cid}")
        seen.add(cid)
        raw_digest, claim_digest, sources = AUTHORING_DELTA[cid]
        if card_digest(card) != raw_digest:
            raise ValueError(f"Wave 3o raw authoring preimage drift: {cid}")
        claim = claims[cid]
        if claim["effective_claim_digest"] != claim_digest:
            raise ValueError(f"Wave 3o Research claim digest drift: {cid}")
        if tuple(claim["source_ids"]) != sources:
            raise ValueError(f"Wave 3o Research source set drift: {cid}")
        card["sources"] = list(sources)
        if cid in EXPLANATION_DELTA:
            card["explanation"] = EXPLANATION_DELTA[cid]
        if cid == "w3q_111":
            card["question"] = QUESTION_111
            card["options"][card["correct"]] = ANSWER_111
    if seen != set(AUTHORING_DELTA):
        raise ValueError("Wave 3o authoring target set drift")
    return result
