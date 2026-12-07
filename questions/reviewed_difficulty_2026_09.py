"""Explicit editorial cognitive difficulty for the complete production question bank.

Difficulty is about the task a learner must perform, not about whether a card
contains Greek, history, or long words.

* base: locate, recall, or recognize one direct textual fact;
* core: connect clauses, follow an argument, or explain a contextual relation;
* advanced: discriminate serious exegetical/historical alternatives, work with
  syntax/semantics, intertextual evidence, or multi-step theological synthesis.

The map is deliberately explicit by stable question ID.  It does not infer a
level from claim_type and it does not relabel all cards in a pool just because
the pool happens to be named "medium" or "hard".
"""
from __future__ import annotations

from copy import deepcopy

LEVEL_REVIEW_ID = "chapter3-5-cognitive-levels-2026-12-v5"
VALID_LEVELS = frozenset({"base", "core", "advanced"})


_BASE_IDS = frozenset(
    {
        # The two Easy courses are intentionally the entry-level textual layer.
        "easy_01", "easy_02", "easy_03", "easy_04", "easy_05",
        "easy_06", "easy_07", "easy_08", "easy_09", "easy_10",
        "easy_11", "easy_12", "easy_13", "easy_14", "easy_15",
        "easy_es2_01", "easy_es2_02", "easy_es2_03", "easy_es2_04", "easy_es2_05",
        "easy_es2_06", "easy_es2_07", "easy_es2_08", "easy_es2_09", "easy_es2_10",
        "easy17_01", "easy17_02", "easy17_03", "easy17_04", "easy17_05",
        "easy17_06", "easy17_07", "easy17_08", "easy17_09", "easy17_10",
        "easy17_11", "easy17_12", "easy17_13", "easy17_14", "easy17_15",
        "easy17_es2_01", "easy17_es2_02", "easy17_es2_03", "easy17_es2_04",
        "easy17_es2_05", "easy17_es2_06", "easy17_es2_07", "easy17_es2_08",
        "easy17_es2_09", "easy17_es2_10",

        # Medium-labelled cards that are actually one-step recall/recognition.
        "med_02", "med_04", "med_05", "med_08", "med_09", "med_10", "med_11",
        "med_12",
        "med17_07", "med17_09", "med17_11", "med17_12",

        # Hard-labelled cards whose present cognitive task is still direct recall.
        "hard_04", "hard_05", "hard_07",

        # TMS entry layer.
        "tms1_easy_01", "tms1_easy_02", "tms1_easy_03",

        # Context/history: direct chronology, names, places, and source recall.
        "nero_01", "nero_02", "nero_03", "nero_04", "nero_06", "nero_07",
        "nero_08", "nero_09", "nero_10", "nero_12", "nero_13", "nero_14",
        "geo_01", "geo_02", "geo_03", "geo_04", "geo_05", "geo_06",
        "geo_08", "geo_09", "geo_10",

        # Linguistics: direct gloss/source recognition remains entry-level even
        # when the prompt contains Greek.
        "ling1_02", "ling1_09", "ling1_15",
        "ling2_03", "ling2_07", "ling2_14",
        "ling3_01", "ling3_12",

        # Introduction: direct identification/recall of an argument, witness,
        # scholar, period, theory, or outline.
        "intro1_01", "intro1_03", "intro1_04", "intro1_06", "intro1_09",
        "intro1_10", "intro1_11", "intro1_13", "intro1_14",
        "intro2_03", "intro2_10", "intro2_11",
        "intro3_03", "intro3_11", "intro3_15",

        # Practical pool: this one item is direct textual recall despite living
        # in an application course.
        "prac_06",

        # Chapter 2 direct text, morphology, and source recognition.
        "ch2_text_001", "ch2_text_002", "ch2_text_003", "ch2_text_004",
        "ch2_text_005", "ch2_text_006", "ch2_text_007", "ch2_text_008",
        "ch2_text_009", "ch2_text_010", "ch2_text_011", "ch2_text_012",
        "ch2_text_013", "ch2_text_014", "ch2_text_015", "ch2_text_016",
        "ch2_text_017", "ch2_text_018", "ch2_text_019", "ch2_text_020",
        "ch2_text_021", "ch2_text_022", "ch2_text_023", "ch2_text_024",
        "ch2_text_025", "ch2_text_026", "ch2_text_027", "ch2_text_028",
        "ch2_text_029", "ch2_text_030",
        "ch2_gr_001", "ch2_gr_003", "ch2_gr_004", "ch2_gr_005",
        "ch2_gr_008", "ch2_gr_009", "ch2_gr_010", "ch2_gr_012",
        "ch2_gr_013", "ch2_gr_014", "ch2_gr_015", "ch2_gr_016",
        "ch2_gr_017",
        "ch2_ot_001", "ch2_ot_002", "ch2_ot_003", "ch2_ot_004",
        "ch2_ot_005", "ch2_ot_006", "ch2_ot_007", "ch2_ot_008",
        "ch2_ot_009",

        # Chapter 3: explicit AI-editorial classification, owner-authorized candidate.
        "ch3_text_101", "ch3_text_102", "ch3_text_103", "ch3_text_104",
        "ch3_text_105", "ch3_text_106", "ch3_text_107", "ch3_text_108",
        "ch3_text_109", "ch3_text_110", "ch3_text_111", "ch3_text_112",
        "ch3_gr_101", "ch3_gr_103", "ch3_gr_115", "ch3_gr_117",
        "ch3_ot_101", "ch3_ot_103", "ch3_ot_104", "ch3_hist_102",
        "ch3_hist_104", "ch3_hist_106", "ch3_theol_104", "ch3_theol_106",
        "ch3_text_201", "ch3_text_202", "ch3_text_203", "ch3_text_204",
        "ch3_text_205", "ch3_text_206", "ch3_text_207", "ch3_text_208",
        "ch3_gr_201", "ch3_gr_202", "ch3_gr_203", "ch3_gr_204",
        "ch3_gr_205", "ch3_gr_206", "ch3_gr_207", "ch3_gr_208",
        "ch3_gr_209", "ch3_gr_211", "ch3_gr_212", "ch3_text_301",
        "ch3_text_302", "ch3_text_303", "ch3_text_304", "ch3_text_305",
        "ch3_gr_301", "ch3_gr_302", "ch3_gr_303", "ch3_gr_304",
        "ch3_gr_305", "ch3_gr_306", "ch3_gr_307", "ch3_gr_308",
        "ch3_gr_309", "ch3_text_001", "ch3_text_002", "ch3_text_003",
        "ch3_text_004", "ch3_text_005", "ch3_text_006", "ch3_text_007",
        "ch3_text_008", "ch3_text_009", "ch3_text_010", "ch3_gr_001",
        "ch3_gr_002", "ch3_gr_003", "ch3_gr_004", "ch3_gr_005",
        "ch3_gr_006", "ch3_gr_007", "ch3_gr_008", "ch3_gr_009",
        "ch3_gr_010", "ch3_gr_011", "ch3_gr_012", "ch3_gr_013",
        "ch3_gr_014", "ch3_gr_015",

        # Chapter 4: explicit AI-editorial classification, owner-authorized candidate.
        "ch4_text_001", "ch4_text_002", "ch4_text_003", "ch4_text_004",
        "ch4_text_005", "ch4_text_006", "ch4_text_007", "ch4_text_008",
        "ch4_text_009", "ch4_text_010", "ch4_text_011", "ch4_text_012",
        "ch4_text_013", "ch4_gr_001", "ch4_gr_002", "ch4_gr_003",
        "ch4_gr_004", "ch4_gr_005", "ch4_gr_006", "ch4_theol_001",
        "ch4_theol_002", "ch4_theol_003", "ch4_lex_001", "ch4_tc_004",
        "ch4_syn_002",

        # Chapter 5: explicit AI-editorial classification, owner-authorized candidate.
        "ch5_w3q_046", "ch5_w3q_048", "ch5_w3q_049", "ch5_w3q_052",
        "ch5_w3q_055", "ch5_w3q_056", "ch5_w3q_057", "ch5_w3q_060",
        "ch5_w3q_061", "ch5_w3q_064", "ch5_w3q_065", "ch5_w3q_066",
        "ch5_w3q_067", "ch5_w3q_069", "ch5_w3q_070", "ch5_w3q_072",
        "ch5_w3q_076", "ch5_w3q_082", "ch5_w3q_086", "ch5_w3q_090",
        "ch5_w3q_094", "ch5_w3q_095", "ch5_w3q_096", "ch5_w3q_106",
        "ch5_w3q_107", "ch5_w3q_141",
    }
)

_CORE_IDS = frozenset(
    {
        # Medium p1: contextual relations and argument tracing.
        "med_06", "med_07", "med_13", "med_14",
        "med_es2_01", "med_es2_02", "med_es2_03", "med_es2_04", "med_es2_05",
        "med_es2_06", "med_es2_07", "med_es2_08", "med_es2_09", "med_es2_10",

        # Medium p2.
        "med17_01", "med17_02", "med17_03", "med17_05", "med17_06", "med17_08",
        "med17_10", "med17_13", "med17_14",
        "med17_es2_01", "med17_es2_02", "med17_es2_03", "med17_es2_04",
        "med17_es2_05", "med17_es2_06", "med17_es2_07", "med17_es2_08",
        "med17_es2_09", "med17_es2_10",

        # Hard p1 cards that are substantial but do not yet require advanced
        # evidence discrimination.
        "hard_01", "hard_02", "hard_06", "hard_08", "hard_09", "hard_10",
        "hard_14", "hard_15",
        "hard_es2_01", "hard_es2_02", "hard_es2_03", "hard_es2_04",
        "hard_es2_05", "hard_es2_06", "hard_es2_07", "hard_es2_09",
        "hard_es2_10",

        # Hard p2 core exegesis.
        "hard17_02", "hard17_03", "hard17_05", "hard17_10", "hard17_11",
        "hard17_12", "hard17_13", "hard17_15",
        "hard17_es2_01", "hard17_es2_03", "hard17_es2_04", "hard17_es2_05",
        "hard17_es2_07", "hard17_es2_08", "hard17_es2_10",

        # TMS middle/application layer.
        "tms1_med_01", "tms1_med_02", "tms1_med_03", "tms1_med_04",
        "tms1_app_01", "tms1_app_02", "tms1_app_03",

        # Context/history: one-step historical or textual interpretation.
        "nero_05", "nero_11", "nero_15",
        "geo_07",

        # Linguistics: contextual lexical/grammatical relations that require one
        # interpretive step rather than mere recognition.
        "ling1_01", "ling1_04", "ling1_05", "ling1_06", "ling1_10",
        "ling1_11", "ling1_13", "ling1_14",
        "ling2_02", "ling2_04", "ling2_05", "ling2_08", "ling2_10",
        "ling2_11", "ling2_12",
        "ling3_03", "ling3_06", "ling3_07", "ling3_08", "ling3_09",
        "ling3_10", "ling3_11", "ling3_15",

        # Introduction: trace an argument, answer a methodological objection, or
        # connect multiple clauses without requiring full evidence adjudication.
        "intro1_02", "intro1_05", "intro1_07", "intro1_08", "intro1_15",
        "intro2_01", "intro2_02", "intro2_04", "intro2_07", "intro2_08",
        "intro2_09", "intro2_13",
        "intro3_01", "intro3_02", "intro3_06", "intro3_07", "intro3_09",
        "intro3_10", "intro3_14",

        # Practical Chapter-1 application: one-step transfer from the text to a
        # concrete decision, pastoral situation, habit, or ordinary-life case.
        "prac_01", "prac_02", "prac_03", "prac_04", "prac_05", "prac_07",
        "prac_09", "prac_10", "prac_11", "prac_12", "prac_13", "prac_14",
        "prac_15",
        "prac13_01", "prac13_02", "prac13_03", "prac13_04", "prac13_05",
        "prac13_06", "prac13_07", "prac13_08", "prac13_09", "prac13_10",
        "prac13_11",
        "pracSit_01", "pracSit_02", "pracSit_03", "pracSit_04", "pracSit_05",
        "pracSit_06", "pracSit_08", "pracSit_09", "pracSit_10",
        "prac_es2_01", "prac_es2_02", "prac_es2_03", "prac_es2_05",
        "prac_es2_08", "prac_es2_09",

        "prac17_01", "prac17_02", "prac17_03", "prac17_04", "prac17_05",
        "prac17_06", "prac17_07", "prac17_08", "prac17_09", "prac17_10",
        "prac17_12", "prac17_13", "prac17_14",
        "prac17_21", "prac17_22", "prac17_23", "prac17_24", "prac17_25",
        "prac17_26", "prac17_27", "prac17_28",
        "pracSit_12", "pracSit_14", "pracSit_15", "pracSit_16", "pracSit_17",
        "pracSit_19", "pracSit_20",
        "prac17_es2_02", "prac17_es2_04", "prac17_es2_05", "prac17_es2_06",
        "prac17_es2_07", "prac17_es2_09", "prac17_es2_10",

        # Chapter 2 one-step semantics, contextual theology, and application.
        "ch2_gr_006", "ch2_gr_011",
        "ch2_app_001", "ch2_app_002", "ch2_app_003", "ch2_app_005",
        "ch2_app_006",
        "ch2_theol_004", "ch2_theol_006", "ch2_theol_009", "ch2_theol_010",

        # Chapter 3: explicit AI-editorial classification, owner-authorized candidate.
        "ch3_gr_105", "ch3_gr_109", "ch3_gr_111", "ch3_gr_113",
        "ch3_gr_119", "ch3_ot_102", "ch3_ot_105", "ch3_hist_103",
        "ch3_hist_107", "ch3_theol_103", "ch3_theol_105", "ch3_theol_108",
        "ch3_disp_101", "ch3_disp_102", "ch3_disp_104", "ch3_disp_105",
        "ch3_app_101", "ch3_app_103", "ch3_app_104", "ch3_app_105",
        "ch3_app_106", "ch3_app_107", "ch3_ot_202", "ch3_ot_203",
        "ch3_ot_204", "ch3_ot_205", "ch3_ot_206", "ch3_ot_208",
        "ch3_theol_201", "ch3_theol_202", "ch3_theol_203", "ch3_theol_204",
        "ch3_disp_201", "ch3_app_201", "ch3_app_202", "ch3_app_203",
        "ch3_app_204", "ch3_ot_301", "ch3_ot_302", "ch3_ot_303",
        "ch3_theol_303", "ch3_theol_304", "ch3_app_301", "ch3_app_303",
        "ch3_app_304", "ch3_ot_001", "ch3_ot_004", "ch3_theol_002",
        "ch3_theol_005", "ch3_app_001",

        # Chapter 4: explicit AI-editorial classification, owner-authorized candidate.
        "ch4_ot_002", "ch4_syn_001", "ch4_disputed_002", "ch4_disputed_004",
        "ch4_disputed_005", "ch4_course_001", "ch4_tc_001", "ch4_tc_003",
        "ch4_app_001", "ch4_app_002", "ch4_app_004", "ch4_app_005",

        # Chapter 5: explicit AI-editorial classification, owner-authorized candidate.
        "ch5_w3q_047", "ch5_w3q_050", "ch5_w3q_054", "ch5_w3q_058",
        "ch5_w3q_059", "ch5_w3q_063", "ch5_w3q_068", "ch5_w3q_071",
        "ch5_w3q_073", "ch5_w3q_074", "ch5_w3q_075", "ch5_w3q_077",
        "ch5_w3q_081", "ch5_w3q_083", "ch5_w3q_087", "ch5_w3q_089",
        "ch5_w3q_108", "ch5_w3q_109", "ch5_w3q_110", "ch5_w3q_112",
        "ch5_w3q_118", "ch5_w3q_120", "ch5_w3q_134", "ch5_w3q_142",
    }
)

_ADVANCED_IDS = frozenset(
    {
        # Medium-labelled cards whose task really does require historical,
        # lexical, or structural adjudication.
        "med_01", "med_03", "med_15",
        "med17_04", "med17_15",

        # Hard p1: intertext, historical reconstruction, Greek semantics, and
        # multi-step theological synthesis.
        "hard_03", "hard_11", "hard_12", "hard_13", "hard_es2_08",
        "hard_deep_01", "hard_deep_02", "hard_deep_03", "hard_deep_04",
        "hard_deep_05", "hard_deep_11", "hard_deep_12", "hard_deep_13",
        "hard_deep_14", "hard_deep_15",

        # Hard p2.
        "hard17_01", "hard17_04", "hard17_06", "hard17_07", "hard17_08",
        "hard17_09", "hard17_14",
        "hard17_es2_02", "hard17_es2_06", "hard17_es2_09",
        "hard_deep_06", "hard_deep_07", "hard_deep_08", "hard_deep_09",
        "hard_deep_10", "hard_deep_16", "hard_deep_17", "hard_deep_18",
        "hard_deep_19", "hard_deep_20",

        # TMS hard layer after the seminary-depth rewrite.
        "tms1_hard_01", "tms1_hard_02", "tms1_hard_03", "tms1_hard_04",
        "tms1_hard_05",

        # Linguistics: tense/aspect semantics, syntactic judgement,
        # translation comparison, OT/LXX intertext, or cross-text synthesis.
        "ling1_03", "ling1_07", "ling1_08", "ling1_12",
        "ling2_01", "ling2_06", "ling2_09", "ling2_13", "ling2_15",
        "ling3_02", "ling3_04", "ling3_05", "ling3_13", "ling3_14",

        # Introduction: evaluate historical evidence, literary dependence,
        # argument from silence, audience reconstruction, disputed structure,
        # covenant identity, provenance, or the cumulative authorship case.
        "intro1_12",
        "intro2_05", "intro2_06", "intro2_12", "intro2_14", "intro2_15",
        "intro2_16",
        "intro3_04", "intro3_05", "intro3_08", "intro3_12", "intro3_13",
        "intro3_16",

        # Practical advanced: intertextual or multi-step pastoral/theological
        # synthesis rather than merely applying one proposition.
        "prac_08", "prac13_12", "pracSit_07",
        "prac_es2_04", "prac_es2_06", "prac_es2_07", "prac_es2_10",
        "prac17_11", "prac17_15",
        "pracSit_11", "pracSit_13", "pracSit_18",
        "prac17_es2_01", "prac17_es2_03", "prac17_es2_08",

        # Chapter 2 evidence discrimination: lexical/syntactic ambiguity,
        # contested readings, socio-historical reconstruction, and multi-step
        # theological synthesis.
        "ch2_gr_002", "ch2_gr_007",
        "ch2_disputed_001", "ch2_disputed_002", "ch2_disputed_003",
        "ch2_disputed_004",
        "ch2_hist_001", "ch2_hist_003", "ch2_hist_004", "ch2_hist_005",
        "ch2_theol_001", "ch2_theol_002", "ch2_theol_003", "ch2_theol_005",
        "ch2_theol_008",

        # Chapter 3: explicit AI-editorial classification, owner-authorized candidate.
        "ch3_gr_107", "ch3_hist_101", "ch3_hist_105", "ch3_theol_101",
        "ch3_theol_102", "ch3_theol_107", "ch3_disp_103", "ch3_disp_106",
        "ch3_app_102", "ch3_app_108", "ch3_gr_210", "ch3_ot_201",
        "ch3_ot_207", "ch3_ot_304", "ch3_disp_301", "ch3_theol_301",
        "ch3_theol_302", "ch3_app_302", "ch3_ot_002", "ch3_ot_003",
        "ch3_ot_005", "ch3_theol_001", "ch3_theol_003", "ch3_theol_004",
        "ch3_disp_001", "ch3_disp_002", "ch3_disp_003", "ch3_disp_004",
        "ch3_disp_005", "ch3_disp_006", "ch3_app_002", "ch3_app_003",
        "ch3_app_004",

        # Chapter 4: explicit AI-editorial classification, owner-authorized candidate.
        "ch4_ot_001", "ch4_ot_003", "ch4_ot_004", "ch4_disputed_001",
        "ch4_disputed_003", "ch4_disputed_006", "ch4_course_002", "ch4_course_003",
        "ch4_hist_001", "ch4_hist_002", "ch4_hist_003", "ch4_hist_004",
        "ch4_tc_002", "ch4_lex_002", "ch4_app_003",

        # Chapter 5: explicit AI-editorial classification, owner-authorized candidate.
        "ch5_w3q_051", "ch5_w3q_053", "ch5_w3q_062", "ch5_w3q_078",
        "ch5_w3q_079", "ch5_w3q_080", "ch5_w3q_084", "ch5_w3q_085",
        "ch5_w3q_088", "ch5_w3q_105", "ch5_w3q_111", "ch5_w3q_117",
        "ch5_w3q_119", "ch5_w3q_125", "ch5_w3q_126", "ch5_w3q_127",
        "ch5_w3q_128", "ch5_w3q_133", "ch5_w3q_135", "ch5_w3q_136",
        "ch5_w3q_143", "ch5_w3q_144",
    }
)

REVIEWED_LEVEL_BY_ID = {
    **{question_id: "base" for question_id in _BASE_IDS},
    **{question_id: "core" for question_id in _CORE_IDS},
    **{question_id: "advanced" for question_id in _ADVANCED_IDS},
}

# All production leaf pools now have explicit per-card cognitive levels.
REVIEWED_LEVEL_POOLS = frozenset(
    {
        "easy_p1", "easy_p2",
        "medium_p1", "medium_p2",
        "hard_p1", "hard_p2",
        "tms_deep",
        "linguistics_ch1", "linguistics_ch1_2", "linguistics_ch1_3",
        "nero", "geography",
        "intro1", "intro2", "intro3",
        "practical_p1", "practical_p2",
        "chapter2", "chapter3", "chapter4", "chapter5",
    }
)


def apply_reviewed_level(item: dict, *, pool_key: str) -> dict:
    """Attach a reviewed cognitive level without mutating the input card."""
    reviewed = deepcopy(item)
    if pool_key not in REVIEWED_LEVEL_POOLS:
        return reviewed

    question_id = str(reviewed.get("id") or "").strip()
    level = REVIEWED_LEVEL_BY_ID.get(question_id)
    if level is None:
        raise ValueError(
            f"{pool_key}/{question_id}: exposed difficulty course lacks reviewed level"
        )
    if level not in VALID_LEVELS:
        raise ValueError(f"{question_id}: invalid reviewed level {level!r}")
    reviewed["level"] = level
    return reviewed


def reviewed_level_counts() -> dict[str, int]:
    return {
        level: sum(1 for value in REVIEWED_LEVEL_BY_ID.values() if value == level)
        for level in ("base", "core", "advanced")
    }


def _assert_review_map() -> None:
    overlap = (
        (_BASE_IDS & _CORE_IDS)
        | (_BASE_IDS & _ADVANCED_IDS)
        | (_CORE_IDS & _ADVANCED_IDS)
    )
    if overlap:
        raise ValueError(f"difficulty review assigns multiple levels: {sorted(overlap)}")
    if len(REVIEWED_LEVEL_BY_ID) != 759:
        raise ValueError(
            "difficulty review must cover exactly 759 individually classified production cards; "
            f"got {len(REVIEWED_LEVEL_BY_ID)}"
        )
    if reviewed_level_counts() != {"base": 298, "core": 289, "advanced": 172}:
        raise ValueError(f"unexpected difficulty distribution: {reviewed_level_counts()}")


_assert_review_map()

__all__ = [
    "LEVEL_REVIEW_ID",
    "REVIEWED_LEVEL_BY_ID",
    "REVIEWED_LEVEL_POOLS",
    "VALID_LEVELS",
    "apply_reviewed_level",
    "reviewed_level_counts",
]
