import copy
import logging
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace

import pytest

import database
from web_api import quiz as quiz_module
from web_api import result_store


_MISSING = object()


def _now_utc_naive():
    return datetime.now(UTC).replace(tzinfo=None)


def _get_path(doc, path):
    value = doc
    for part in path.split("."):
        if not isinstance(value, dict) or part not in value:
            return _MISSING
        value = value[part]
    return value


def _set_path(doc, path, value):
    target = doc
    parts = path.split(".")
    for part in parts[:-1]:
        target = target.setdefault(part, {})
    target[parts[-1]] = copy.deepcopy(value)


def _unset_path(doc, path):
    target = doc
    parts = path.split(".")
    for part in parts[:-1]:
        if not isinstance(target, dict) or part not in target:
            return
        target = target[part]
    if isinstance(target, dict):
        target.pop(parts[-1], None)


class FakeUserCollection:
    def __init__(self, doc):
        self.doc = copy.deepcopy(doc)

    def find_one(self, query, *args, **kwargs):
        if self._matches(query):
            return copy.deepcopy(self.doc)
        return None

    def _matches(self, query):
        for field, expected in query.items():
            actual = _get_path(self.doc, field)
            if isinstance(expected, dict) and "$exists" in expected:
                if (actual is not _MISSING) != bool(expected["$exists"]):
                    return False
            elif actual is _MISSING or actual != expected:
                return False
        return True

    def update_one(self, query, update, **kwargs):
        if not self._matches(query):
            return SimpleNamespace(modified_count=0)

        for field, amount in update.get("$inc", {}).items():
            current = _get_path(self.doc, field)
            _set_path(self.doc, field, (0 if current is _MISSING else current) + amount)
        for field, value in update.get("$set", {}).items():
            _set_path(self.doc, field, value)
        for field, value in update.get("$max", {}).items():
            current = _get_path(self.doc, field)
            if current is _MISSING or value > current:
                _set_path(self.doc, field, value)
        for field in update.get("$unset", {}):
            _unset_path(self.doc, field)
        return SimpleNamespace(modified_count=1)


class FakeSessionCollection:
    def __init__(self, doc):
        self.doc = copy.deepcopy(doc) if doc is not None else None

    def _matches(self, query):
        if self.doc is None:
            return False
        return all(
            self.doc.get(key) in value["$in"]
            if isinstance(value, dict) and set(value) == {"$in"}
            else self.doc.get(key) == value
            for key, value in query.items()
        )

    def find_one(self, query, *args, **kwargs):
        if self._matches(query):
            return copy.deepcopy(self.doc)
        return None

    def update_one(self, query, update, **kwargs):
        if not self._matches(query):
            return SimpleNamespace(modified_count=0)
        for field, value in update.get("$set", {}).items():
            self.doc[field] = copy.deepcopy(value)
        return SimpleNamespace(modified_count=1)


class FakeDB:
    def __init__(self, sessions):
        self.sessions = sessions

    def __getitem__(self, name):
        assert name == "miniapp_sessions"
        return self.sessions


def base_user(user_id=123):
    return {
        "_id": str(user_id),
        "username": "tester",
        "first_name": "Test",
        "total_points": 0,
        "total_tests": 0,
        "total_questions_answered": 0,
        "total_correct_answers": 0,
        "total_time_spent": 0,
        "easy_p1_attempts": 0,
        "easy_p1_correct": 0,
        "easy_p1_total": 0,
        "easy_p1_best_score": 0,
        "random20_attempts": 0,
        "random20_correct": 0,
        "random20_total": 0,
        "random20_best_score": 0,
        "perfect_count": 0,
        "max_streak_ever": 0,
        "daily_activity_streak": 0,
        "daily_activity_last": "",
        "last_daily_bonus": "",
        "challenge_streak_count": 0,
        "challenge_streak_last_date": "",
        "achievements": {},
    }


def test_regular_result_receipt_prevents_duplicate_aggregate(monkeypatch):
    users = FakeUserCollection(base_user())
    monkeypatch.setattr(database, "collection", users)

    first = result_store.apply_regular_result_once(
        user_id=123,
        result_id="session-regular",
        username="tester",
        first_name="Test",
        level_key="easy_p1",
        score=7,
        total=10,
        time_seconds=30,
        score_multiplier=1.0,
        is_perfect=False,
        max_streak=3,
    )
    second = result_store.apply_regular_result_once(
        user_id=123,
        result_id="session-regular",
        username="tester",
        first_name="Test",
        level_key="easy_p1",
        score=7,
        total=10,
        time_seconds=30,
        score_multiplier=1.0,
        is_perfect=False,
        max_streak=3,
    )

    assert first == second
    assert first["points"] == 12  # 7 base + first-test daily bonus 5
    assert first["daily_bonus"] == 5
    assert users.doc["total_tests"] == 1
    assert users.doc["easy_p1_attempts"] == 1
    assert users.doc["total_points"] == 12
    assert users.doc["miniapp_result_receipts"]["session-regular"]["points"] == 12


def test_challenge_receipt_prevents_duplicate_bonus_and_achievement(monkeypatch):
    users = FakeUserCollection(base_user())
    monkeypatch.setattr(database, "collection", users)
    projections = []
    monkeypatch.setattr(result_store, "_sync_weekly_challenge_result", lambda **kw: projections.append(kw))

    first = result_store.apply_challenge_result_once(
        user_id=123,
        result_id="session-challenge",
        username="tester",
        first_name="Test",
        mode="random20",
        score=20,
        total=20,
        time_seconds=90,
    )
    second = result_store.apply_challenge_result_once(
        user_id=123,
        result_id="session-challenge",
        username="tester",
        first_name="Test",
        mode="random20",
        score=20,
        total=20,
        time_seconds=90,
    )

    assert first == second
    assert first["points"] == 120  # 20 base + Perfect-20 daily Challenge bonus 100
    assert first["daily_bonus"] == 100
    assert "⭐ Perfect 20 — разблокировано!" in first["new_achievements"]
    assert users.doc["total_tests"] == 1
    assert users.doc["random20_attempts"] == 1
    assert users.doc["total_points"] == 120
    assert (first["score"], first["total"], first["time_seconds"]) == (20, 20, 90.0)
    assert len(projections) == 2
    assert all(item["time_seconds"] == 90.0 for item in projections)
    assert "perfect_20" in users.doc["achievements"]


def test_finalizer_recovers_after_crash_between_user_update_and_session_finish(monkeypatch):
    users = FakeUserCollection(base_user())
    monkeypatch.setattr(database, "collection", users)

    session = {
        "_id": "session-crash",
        "user_id": "123",
        "status": "finalizing",
        "leaderboard_recorded": True,
        "question_count": 10,
        "questions": [],
        "correct_count": 7,
        "started_at_dt": quiz_module._now(),
        "is_challenge": False,
        "stats_level_key": "easy_p1",
        "score_multiplier": 1.0,
        "max_streak": 3,
    }
    sessions = FakeSessionCollection(session)
    monkeypatch.setattr(quiz_module, "miniapp_sessions", lambda: sessions)

    applied_before_crash = result_store.apply_regular_result_once(
        user_id=123,
        result_id="session-crash",
        username="tester",
        first_name="Test",
        level_key="easy_p1",
        score=7,
        total=10,
        time_seconds=30,
        score_multiplier=1.0,
        is_perfect=False,
        max_streak=3,
    )
    assert applied_before_crash["points"] == 12
    assert users.doc["total_tests"] == 1

    recovered = quiz_module._finalize_quiz(
        sessions.find_one({"_id": "session-crash"}),
        {"id": 123, "username": "tester", "first_name": "Test"},
    )

    assert recovered["points"] == 12
    assert recovered["daily_bonus"] == 5
    assert sessions.doc["status"] == "finished"
    assert users.doc["total_tests"] == 1
    assert users.doc["easy_p1_attempts"] == 1
    assert users.doc["total_points"] == 12


def test_old_receipt_is_kept_while_session_is_recoverable(monkeypatch):
    user = base_user()
    user["miniapp_result_receipts"] = {
        "session-finalizing": {
            "points": 12,
            "daily_bonus": 5,
            "new_achievements": [],
            "applied_at": _now_utc_naive() - timedelta(days=2),
        }
    }
    users = FakeUserCollection(user)
    sessions = FakeSessionCollection(
        {"_id": "session-finalizing", "user_id": "123", "status": "finalizing"}
    )
    monkeypatch.setattr(database, "collection", users)
    monkeypatch.setattr(database, "db", FakeDB(sessions), raising=False)

    result_store._prune_old_receipts(123)

    assert "session-finalizing" in users.doc["miniapp_result_receipts"]


def test_old_receipt_is_pruned_after_source_session_disappears(monkeypatch):
    user = base_user()
    user["miniapp_result_receipts"] = {
        "session-gone": {
            "points": 12,
            "daily_bonus": 5,
            "new_achievements": [],
            "applied_at": _now_utc_naive() - timedelta(days=2),
        }
    }
    users = FakeUserCollection(user)
    monkeypatch.setattr(database, "collection", users)
    monkeypatch.setattr(database, "db", FakeDB(FakeSessionCollection(None)), raising=False)

    result_store._prune_old_receipts(123)

    assert "session-gone" not in users.doc.get("miniapp_result_receipts", {})


def test_result_store_exception_logging_redacts_result_id_and_payload(monkeypatch, caplog):
    class BrokenCollection:
        def update_one(self, *_args, **_kwargs):
            raise RuntimeError("provider-sensitive-marker")

    monkeypatch.setattr(result_store, "_user_collection", lambda: BrokenCollection())
    with caplog.at_level(logging.ERROR, logger=result_store.__name__):
        stored = result_store._persist_once(
            123,
            "session-sensitive-id",
            {},
            {"kind": "regular"},
        )

    assert stored is None
    assert "failed to persist Mini App result receipt (RuntimeError)" in caplog.text
    assert "session-sensitive-id" not in caplog.text
    assert "provider-sensitive-marker" not in caplog.text


def test_result_store_source_has_no_traceback_or_result_id_logging():
    source = Path(result_store.__file__).read_text(encoding="utf-8")
    assert "logger.exception(" not in source
    assert "exc_info=True" not in source
    for line in source.splitlines():
        if "logger." in line or "_log_result_store_failure(" in line:
            assert "result_id" not in line

def _completed_attempt(status="finalizing"):
    return {
        "_id": "session-race",
        "user_id": "123",
        "status": status,
        "leaderboard_recorded": True,
        "question_count": 10,
        "current_index": 10,
        "correct_count": 7,
        "started_at_dt": quiz_module._now() - timedelta(seconds=30),
        "completed_at_dt": quiz_module._now(),
        "completion_time_protocol": quiz_module.COMPLETION_TIME_PROTOCOL_DURABLE,
        "is_challenge": False,
        "stats_level_key": "easy_p1",
        "score_multiplier": 1.0,
        "max_streak": 3,
    }


def _finish_other_worker(sessions):
    sessions.doc.update({
        "status": "finished",
        "finished_at_dt": quiz_module._now(),
        "awarded_points": 12,
        "daily_bonus": 5,
        "new_achievements": [],
    })
    return copy.deepcopy(sessions.doc)


def test_stale_finalizing_snapshot_cannot_reopen_finished_attempt(monkeypatch):
    snapshot = _completed_attempt()
    sessions = FakeSessionCollection(snapshot)
    before = _finish_other_worker(sessions)
    monkeypatch.setattr(quiz_module, "miniapp_sessions", lambda: sessions)

    def forbidden(**kwargs):
        raise AssertionError("finished result must not be applied again")

    monkeypatch.setattr(quiz_module, "apply_regular_result_once", forbidden)
    assert quiz_module._finalize_quiz(snapshot, {"id": 123}) == {
        "points": 12, "daily_bonus": 5, "new_achievements": [],
    }
    assert sessions.doc == before


def test_late_scoring_failure_cannot_downgrade_finished_attempt(monkeypatch):
    snapshot = _completed_attempt()
    sessions = FakeSessionCollection(snapshot)
    monkeypatch.setattr(quiz_module, "miniapp_sessions", lambda: sessions)
    finished = []

    def interrupted(**kwargs):
        finished.append(_finish_other_worker(sessions))
        raise RuntimeError("late worker failure")

    monkeypatch.setattr(quiz_module, "apply_regular_result_once", interrupted)
    assert quiz_module._finalize_quiz(snapshot, {"id": 123}) == {
        "points": 12, "daily_bonus": 5, "new_achievements": [],
    }
    assert sessions.doc == finished[0]


def test_late_success_cannot_rewrite_finished_snapshot(monkeypatch):
    snapshot = _completed_attempt()
    sessions = FakeSessionCollection(snapshot)
    monkeypatch.setattr(quiz_module, "miniapp_sessions", lambda: sessions)
    finished = []

    def late_success(**kwargs):
        finished.append(_finish_other_worker(sessions))
        return {"points": 99, "daily_bonus": 0, "new_achievements": []}

    monkeypatch.setattr(quiz_module, "apply_regular_result_once", late_success)
    assert quiz_module._finalize_quiz(snapshot, {"id": 123}) == {
        "points": 12, "daily_bonus": 5, "new_achievements": [],
    }
    assert sessions.doc == finished[0]


def test_deleted_claimed_session_does_not_apply_stale_result(monkeypatch):
    snapshot = _completed_attempt()
    sessions = FakeSessionCollection(None)
    monkeypatch.setattr(quiz_module, "miniapp_sessions", lambda: sessions)
    calls = []

    def unexpected(**kwargs):
        calls.append(kwargs)
        return {"points": 12, "daily_bonus": 5, "new_achievements": []}

    monkeypatch.setattr(quiz_module, "apply_regular_result_once", unexpected)
    assert quiz_module._finalize_quiz(snapshot, {"id": 123}) is None
    assert calls == []


def test_score_error_remains_recoverable_until_result_is_finished(monkeypatch):
    snapshot = _completed_attempt("score_error")
    sessions = FakeSessionCollection(snapshot)
    monkeypatch.setattr(quiz_module, "miniapp_sessions", lambda: sessions)
    monkeypatch.setattr(quiz_module, "apply_regular_result_once", lambda **kwargs: {
        "points": 12, "daily_bonus": 5, "new_achievements": [],
    })
    assert quiz_module._finalize_quiz(snapshot, {"id": 123}) == {
        "points": 12, "daily_bonus": 5, "new_achievements": [],
    }
    assert sessions.doc["status"] == "finished"

def test_new_challenge_receipt_survives_weekly_store_outage(monkeypatch):
    users = FakeUserCollection(base_user())
    monkeypatch.setattr(database, "collection", users)
    monkeypatch.setattr(database, "db", None, raising=False)
    monkeypatch.setattr(database, "weekly_lb_collection", None)
    kwargs = {
        "user_id": 123, "result_id": "session-weekly-outage",
        "username": "tester", "first_name": "Test",
        "mode": "random20", "score": 20, "total": 20, "time_seconds": 90,
    }
    with pytest.raises(RuntimeError, match="weekly leaderboard collection"):
        result_store.apply_challenge_result_once(**kwargs)
    assert users.doc["total_tests"] == 1
    assert users.doc["total_points"] == 120
    receipt = copy.deepcopy(
        users.doc["miniapp_result_receipts"]["session-weekly-outage"]
    )
    assert (receipt["score"], receipt["total"], receipt["time_seconds"]) == (20, 20, 90)

    class RecoveredWeekly:
        def __init__(self):
            self.doc = None

        def find_one(self, query):
            return copy.deepcopy(self.doc)

        def insert_one(self, doc):
            self.doc = copy.deepcopy(doc)
            return SimpleNamespace(acknowledged=True)

    weekly = RecoveredWeekly()
    monkeypatch.setattr(database, "weekly_lb_collection", weekly)
    assert result_store.apply_challenge_result_once(
        **{**kwargs, "time_seconds": 1}
    ) == receipt
    assert users.doc["total_tests"] == 1
    assert users.doc["total_points"] == 120
    assert weekly.doc["best_time"] == 90

@pytest.mark.parametrize("challenge", [False, True])
def test_first_delayed_result_uses_completion_day_and_week(monkeypatch, challenge):
    completed = datetime(2026, 8, 9, 23, 59, 59)
    processed = datetime(2026, 8, 10, 0, 0, 2)
    users = FakeUserCollection(base_user())
    projections = []
    monkeypatch.setattr(database, "collection", users)
    monkeypatch.setattr(database, "db", None, raising=False)
    monkeypatch.setattr(result_store, "_now_utc_naive", lambda: processed)
    monkeypatch.setattr(result_store, "_sync_weekly_challenge_result", lambda **kw: projections.append(kw))
    kwargs = dict(user_id=123, result_id="calendar-1", username="tester",
                  first_name="Test", time_seconds=90, completed_at=completed)
    if challenge:
        receipt = result_store.apply_challenge_result_once(
            **kwargs, mode="random20", score=20, total=20,
        )
        assert receipt["week_id"] == "2026-W32"
        assert projections[0]["week_id"] == "2026-W32"
        assert users.doc["random20_last_bonus_date"] == "2026-08-09"
        assert users.doc["challenge_streak_last_date"] == "2026-08-09"
        assert receipt["daily_bonus"] == 100
    else:
        receipt = result_store.apply_regular_result_once(
            **kwargs, level_key="easy_p1", score=10, total=10,
            score_multiplier=1, is_perfect=True, max_streak=10,
        )
        assert users.doc["last_daily_bonus"] == "2026-08-09"
        assert users.doc["daily_activity_last"] == "2026-08-09"
        assert users.doc["last_perfect_date"] == "2026-08-09"
        assert receipt["daily_bonus"] == 5
    assert receipt["completed_at"] == completed.isoformat()


@pytest.mark.parametrize("challenge", [False, True])
def test_miniapp_respects_telegram_reserved_bonus_owner(monkeypatch, challenge):
    completed = datetime(2026, 8, 9, 12)
    user = base_user()
    if challenge:
        user["challenge_bonus_result_owners"] = {"random20": {"20260809": "telegram-owner"}}
    else:
        user["normal_bonus_result_owners"] = {"20260809": "telegram-owner"}
    users = FakeUserCollection(user)
    monkeypatch.setattr(database, "collection", users)
    monkeypatch.setattr(database, "db", None, raising=False)
    monkeypatch.setattr(result_store, "_now_utc_naive", lambda: completed)
    monkeypatch.setattr(result_store, "_sync_weekly_challenge_result", lambda **_: None)
    kwargs = dict(user_id=123, result_id="other-surface", username="tester",
                  first_name="Test", time_seconds=90, completed_at=completed)
    if challenge:
        receipt = result_store.apply_challenge_result_once(**kwargs, mode="random20", score=20, total=20)
        assert users.doc["challenge_bonus_result_owners"]["random20"]["20260809"] == "telegram-owner"
        assert receipt["points"] == 20
    else:
        receipt = result_store.apply_regular_result_once(
            **kwargs, level_key="easy_p1", score=7, total=10,
            score_multiplier=1, is_perfect=False, max_streak=3,
        )
        assert users.doc["normal_bonus_result_owners"]["20260809"] == "telegram-owner"
        assert receipt["points"] == 7
    assert receipt["daily_bonus"] == 0


@pytest.mark.parametrize("challenge", [False, True])
def test_late_unapplied_result_cannot_rewind_newer_calendar_state(monkeypatch, challenge):
    completed = datetime(2026, 8, 9, 23, 59)
    user = base_user()
    user["daily_activity_last"] = "2026-08-10"
    user["daily_activity_streak"] = 4
    users = FakeUserCollection(user)
    monkeypatch.setattr(database, "collection", users)
    monkeypatch.setattr(database, "db", None, raising=False)
    monkeypatch.setattr(result_store, "_now_utc_naive", lambda: datetime(2026, 8, 10, 12))
    monkeypatch.setattr(result_store, "_sync_weekly_challenge_result", lambda **_: pytest.fail("unexpected projection"))
    kwargs = dict(user_id=123, result_id="calendar-stale", username="tester",
                  first_name="Test", time_seconds=90, completed_at=completed)
    with pytest.raises(RuntimeError, match="predates"):
        if challenge:
            result_store.apply_challenge_result_once(**kwargs, mode="random20", score=20, total=20)
        else:
            result_store.apply_regular_result_once(
                **kwargs, level_key="easy_p1", score=7, total=10,
                score_multiplier=1, is_perfect=False, max_streak=3,
            )
    assert users.doc == user


@pytest.mark.parametrize("challenge", [False, True])
def test_first_miniapp_result_reserves_shared_bonus_owner(monkeypatch, challenge):
    completed = datetime(2026, 8, 9, 12)
    users = FakeUserCollection(base_user())
    monkeypatch.setattr(database, "collection", users)
    monkeypatch.setattr(database, "db", None, raising=False)
    monkeypatch.setattr(result_store, "_now_utc_naive", lambda: completed)
    monkeypatch.setattr(result_store, "_sync_weekly_challenge_result", lambda **_: None)
    kwargs = dict(user_id=123, result_id="calendar-owner", username="tester",
                  first_name="Test", time_seconds=90, completed_at=completed)
    if challenge:
        receipt = result_store.apply_challenge_result_once(**kwargs, mode="random20", score=20, total=20)
        assert users.doc["challenge_bonus_result_owners"]["random20"]["20260809"]
        assert receipt["daily_bonus"] == 100
    else:
        receipt = result_store.apply_regular_result_once(
            **kwargs, level_key="easy_p1", score=7, total=10,
            score_multiplier=1, is_perfect=False, max_streak=3,
        )
        assert users.doc["normal_bonus_result_owners"]["20260809"]
        assert receipt["daily_bonus"] == 5

    from legacy_bonus_store import (
        claim_challenge_bonus_for_result, claim_daily_bonus_for_result,
    )

    points = users.doc["total_points"]
    if challenge:
        later = claim_challenge_bonus_for_result(
            user_id=123, result_id="later-telegram-result",
            day="2026-08-09", mode="random20", score=20,
        )
    else:
        later = claim_daily_bonus_for_result(
            user_id=123, result_id="later-telegram-result",
            day="2026-08-09", daily_streak=1,
        )
    assert later["bonus"] == 0
    assert users.doc["total_points"] == points
