import asyncio
from types import SimpleNamespace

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
    assert "\U0001F525\u00D73" in text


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
    data = {"attempt_id": "attempt-fixture-alpha"}
    payload = quiz._next_question_payload(data, 4)
    parsed = quiz._parse_next_question_payload(payload)
    assert parsed is not None
    token, index = parsed
    assert index == 4
    assert quiz.callback_matches_session(token, "attempt-fixture-alpha")
    assert not quiz.callback_matches_session(token, "another-attempt")


def test_next_question_callback_rejects_malformed_and_noncanonical_payloads():
    assert quiz._parse_next_question_payload("qn:short:1") is None
    assert quiz._parse_next_question_payload("qn:AAAAAAAAAAAA:-1") is None
    assert quiz._parse_next_question_payload("qn:AAAAAAAAAAAA:01") is None
    assert quiz._parse_next_question_payload("qn:AAAAAAAAAAAA:1:extra") is None


def test_timeout_feedback_keeps_the_timed_flow_compact():
    text = quiz._answer_feedback_text(
        {"explanation": "Прочитай контекст стиха.", "verse": "1:7"},
        is_correct=False,
        correct_text="Испытание веры",
        timeout_seconds=10,
        include_explanation=False,
    )
    assert "Время вышло (10 сек)" in text
    assert "Испытание веры" in text
    assert "Прочитай контекст стиха." not in text
    assert "1:7" not in text


def test_production_registers_attempt_bound_continue_callback():
    from pathlib import Path

    production = (Path(__file__).resolve().parents[1] / "telegram_production.py").read_text(
        encoding="utf-8"
    )
    assert "quiz.quiz_next_handler" in production
    assert 'pattern=r"^qn:[A-Za-z0-9_-]{12}:\\d+$"' in production


def test_only_untimed_learning_quizzes_pause_for_explanations():
    assert quiz._uses_manual_learning_feedback({"is_challenge": False, "quiz_time_limit": None})
    assert not quiz._uses_manual_learning_feedback({"is_challenge": False, "quiz_time_limit": 15})
    assert not quiz._uses_manual_learning_feedback({"is_challenge": True, "challenge_time_limit": None})
    assert not quiz._uses_manual_learning_feedback({"is_challenge": True, "challenge_time_limit": 10})


def test_continue_handler_advances_only_the_current_feedback_message(monkeypatch):
    user_id = 314
    data = {
        "attempt_id": "attempt-continue-314",
        "questions": [{}, {}],
        "current_question": 1,
        "awaiting_next_index": 1,
        "quiz_chat_id": 2718,
        "quiz_message_id": 1618,
        "is_challenge": False,
    }
    payload = quiz._next_question_payload(data, 1)
    calls = []

    async def answer(*args, **kwargs):
        calls.append("answered")

    async def send_question(bot, target_user_id):
        calls.append(("next", bot, target_user_id))

    query = SimpleNamespace(
        data=payload,
        from_user=SimpleNamespace(id=user_id),
        message=SimpleNamespace(chat_id=2718, message_id=1618),
        answer=answer,
    )
    update = SimpleNamespace(callback_query=query)
    bot = object()
    context = SimpleNamespace(bot=bot)
    monkeypatch.setitem(quiz.user_data, user_id, data)
    monkeypatch.setattr(quiz, "get_user_lock", lambda _user_id: asyncio.Lock())
    monkeypatch.setattr(quiz, "send_question", send_question)

    try:
        asyncio.run(quiz.quiz_next_handler(update, context))
    finally:
        quiz.user_data.pop(user_id, None)

    assert calls == ["answered", ("next", bot, user_id)]
    assert data["awaiting_next_index"] is None


def test_continue_handler_rejects_a_stale_feedback_message(monkeypatch):
    user_id = 315
    data = {
        "attempt_id": "attempt-continue-315",
        "questions": [{}, {}],
        "current_question": 1,
        "awaiting_next_index": 1,
        "quiz_chat_id": 2718,
        "quiz_message_id": 1618,
        "is_challenge": False,
    }
    payload = quiz._next_question_payload(data, 1)
    calls = []

    async def answer(*args, **kwargs):
        calls.append("answered")

    async def send_question(bot, target_user_id):
        calls.append("next")

    query = SimpleNamespace(
        data=payload,
        from_user=SimpleNamespace(id=user_id),
        message=SimpleNamespace(chat_id=2718, message_id=9999),
        answer=answer,
    )
    update = SimpleNamespace(callback_query=query)
    context = SimpleNamespace(bot=object())
    monkeypatch.setitem(quiz.user_data, user_id, data)
    monkeypatch.setattr(quiz, "get_user_lock", lambda _user_id: asyncio.Lock())
    monkeypatch.setattr(quiz, "send_question", send_question)

    try:
        asyncio.run(quiz.quiz_next_handler(update, context))
    finally:
        quiz.user_data.pop(user_id, None)

    assert calls == ["answered"]
    assert data["awaiting_next_index"] == 1


def test_learning_pause_requires_actual_explanation_or_scripture_reference():
    learning = {"is_challenge": False, "quiz_time_limit": None}
    timed = {"is_challenge": False, "quiz_time_limit": 15}
    competitive = {"is_challenge": True, "quiz_time_limit": None}

    assert quiz._question_has_learning_note({"explanation": "Контекст ответа."})
    assert quiz._question_has_learning_note({"verse": "1:3"})
    assert not quiz._question_has_learning_note({"question": "Вопрос без пояснения"})
    assert not quiz._question_has_learning_note(None)

    assert quiz._should_pause_for_learning_feedback(learning, {"explanation": "Контекст ответа."})
    assert quiz._should_pause_for_learning_feedback(learning, {"verse": "1:3"})
    assert not quiz._should_pause_for_learning_feedback(learning, {"question": "Вопрос без пояснения"})
    assert not quiz._should_pause_for_learning_feedback(timed, {"explanation": "Контекст ответа."})
    assert not quiz._should_pause_for_learning_feedback(competitive, {"explanation": "Контекст ответа."})
