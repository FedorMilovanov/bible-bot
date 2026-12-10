import telegram_quiz_runtime_controller as quiz


def test_correct_feedback_includes_question_explanation_and_scripture_reference():
    text = quiz._answer_feedback_text(
        {"explanation": "Бог возродил нас воскресением Христа.", "verse": "1:3"},
        is_correct=True,
        correct_text="Через воскресение Иисуса Христа",
        streak=3,
    )
    assert "Верно" in text
    assert "Бог возродил нас воскресением Христа." in text
    assert "1:3" in text
    assert "🔥×3" in text


def test_wrong_feedback_explains_the_correct_answer():
    text = quiz._answer_feedback_text(
        {"explanation": "См. контекст послания.", "verse": "1:5"},
        is_correct=False,
        correct_text="Силою Божией через веру",
    )
    assert "Неверно" in text
    assert "Силою Божией через веру" in text
    assert "Почему?" in text
    assert "1:5" in text


def test_competitive_feedback_remains_compact_and_timed_mode_has_no_explanation():
    text = quiz._answer_feedback_text(
        {"explanation": "Подробное пояснение.", "verse": "1:5"},
        is_correct=True,
        correct_text="Ответ",
        include_explanation=False,
    )
    assert "Верно" in text
    assert "Подробное пояснение" not in text
    assert "1:5" not in text


def test_next_question_callback_is_bound_to_attempt_and_index():
    data = {"attempt_id": "attempt-1234567890"}
    payload = quiz._next_question_payload(data, 4)
    parsed = quiz._parse_next_question_payload(payload)
    assert parsed is not None
    token, index = parsed
    assert index == 4
    assert quiz.callback_matches_session(token, "attempt-1234567890")
    assert not quiz.callback_matches_session(token, "another-attempt")


def test_next_question_callback_rejects_malformed_and_noncanonical_payloads():
    assert quiz._parse_next_question_payload("qn:short:1") is None
    assert quiz._parse_next_question_payload("qn:AAAAAAAAAAAA:-1") is None
    assert quiz._parse_next_question_payload("qn:AAAAAAAAAAAA:01") is None
    assert quiz._parse_next_question_payload("qn:AAAAAAAAAAAA:1:extra") is None
