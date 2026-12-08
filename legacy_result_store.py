"""Crash-safe persistence primitives for legacy Telegram quiz results.

The legacy bot historically wrote one completed result through several independent
Mongo operations. These helpers provide stable per-session receipts and
idempotent follow-up claims so a process crash can safely retry finalization.

Daily and Challenge bonus payout lives in ``legacy_bonus_store``. The first
eligible result owner is reserved here, in the same atomic user-document update
as the base result, so a later result cannot steal a bonus after an earlier
result crashes before its bonus stage.
"""
from __future__ import annotations

import hashlib
import logging
import math
from datetime import UTC, datetime

from pymongo import ReturnDocument
from pymongo.errors import DuplicateKeyError, PyMongoError

import database

logger = logging.getLogger(__name__)

_CHALLENGE_MODES = frozenset({"random20", "hardcore20"})
_QUIZ_MODES = frozenset({"relaxed", "timed", "speed"})
_BASE_CAS_RETRIES = 8


class LegacyResultStoreUnavailable(RuntimeError):
    """Raised when a result stage cannot be made durable in MongoDB."""


def _users():
    collection = getattr(database, "collection", None)
    if collection is None:
        raise LegacyResultStoreUnavailable("user stats collection is unavailable")
    return collection


def _weekly():
    collection = getattr(database, "weekly_lb_collection", None)
    if collection is None:
        raise LegacyResultStoreUnavailable("weekly leaderboard collection is unavailable")
    return collection


def _normalize_result_id(result_id: str) -> str:
    value = str(result_id or "").strip()
    if not value:
        raise ValueError("result_id is required for idempotent legacy scoring")
    return value


def _receipt_digest(result_id: str) -> str:
    return hashlib.sha256(_normalize_result_id(result_id).encode("utf-8")).hexdigest()


def _receipt_path(result_id: str) -> str:
    return f"legacy_result_receipts.{_receipt_digest(result_id)}"


def entry_field(entry: dict, path: str) -> tuple[object | None, bool]:
    current: object = entry
    for part in path.split("."):
        if not isinstance(current, dict) or part not in current:
            return None, False
        current = current[part]
    return current, True


def result_bonus_owner_path(today: str, challenge_mode: str | None) -> str:
    try:
        day_key = datetime.strptime(today, "%Y-%m-%d").strftime("%Y%m%d")
    except (TypeError, ValueError) as exc:
        raise ValueError("result day must be YYYY-MM-DD") from exc
    if challenge_mode is None:
        return f"normal_bonus_result_owners.{day_key}"
    if challenge_mode not in _CHALLENGE_MODES:
        raise ValueError(f"unsupported challenge mode: {challenge_mode}")
    return f"challenge_bonus_result_owners.{challenge_mode}.{day_key}"


def _receipt_streak(value, field: str) -> int:
    if isinstance(value, bool):
        raise LegacyResultStoreUnavailable(f"base result receipt {field} is invalid")
    try:
        parsed = int(value or 0)
    except (TypeError, ValueError) as exc:
        raise LegacyResultStoreUnavailable(
            f"base result receipt {field} is invalid"
        ) from exc
    if parsed < 0:
        raise LegacyResultStoreUnavailable(f"base result receipt {field} is invalid")
    return parsed


def _receipt_snapshot(doc: dict, result_id: str) -> dict:
    """Return the durable per-result snapshot, including older receipt shapes."""
    receipts = doc.get("legacy_result_receipts", {})
    if not isinstance(receipts, dict):
        return {}
    value = receipts.get(_receipt_digest(result_id))
    if isinstance(value, dict):
        completed_at = value.get("completed_at")
        if isinstance(completed_at, datetime):
            completed_at = completed_at.isoformat()
        if not isinstance(completed_at, str) or not completed_at:
            return {}
        result = value.get("result") if isinstance(value.get("result"), dict) else {}
        achievement_state = (
            value.get("achievement_state")
            if isinstance(value.get("achievement_state"), dict)
            else {}
        )
        return {
            "completed_at": completed_at,
            "daily_streak": _receipt_streak(value.get("daily_streak", 0), "daily_streak"),
            "challenge_streak": _receipt_streak(
                value.get("challenge_streak", 0), "challenge_streak"
            ),
            "result": dict(result),
            "achievement_state": dict(achievement_state),
        }
    if isinstance(value, datetime):
        return {
            "completed_at": value.isoformat(),
            "daily_streak": 0,
            "challenge_streak": 0,
            "result": {},
            "achievement_state": {},
        }
    if isinstance(value, str) and value:
        return {
            "completed_at": value,
            "daily_streak": 0,
            "challenge_streak": 0,
            "result": {},
            "achievement_state": {},
        }
    return {}


def _naive_utc(value: datetime) -> datetime:
    if value.tzinfo is None:
        return value
    return value.astimezone(UTC).replace(tzinfo=None)


def _parse_completed_at(value: str | datetime | float | int) -> datetime:
    if isinstance(value, datetime):
        return _naive_utc(value)
    if isinstance(value, str) and value:
        try:
            return _naive_utc(datetime.fromisoformat(value))
        except ValueError as exc:
            raise ValueError("result completion timestamp is invalid") from exc
    try:
        return datetime.fromtimestamp(float(value), UTC).replace(tzinfo=None)
    except (TypeError, ValueError, OSError, OverflowError) as exc:
        raise ValueError("result completion timestamp is invalid") from exc


def result_day(completed_at: str | datetime | float | int) -> str:
    return _parse_completed_at(completed_at).strftime("%Y-%m-%d")


def result_week_id(completed_at: str | datetime | float | int) -> str:
    iso = _parse_completed_at(completed_at).isocalendar()
    return f"{iso.year}-W{iso.week:02d}"


def _finite_nonnegative_float(value, field: str) -> float:
    if isinstance(value, bool):
        raise ValueError(f"{field} must be a finite non-negative number")
    try:
        number = float(value)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{field} must be a finite non-negative number") from exc
    if not math.isfinite(number) or number < 0:
        raise ValueError(f"{field} must be a finite non-negative number")
    return number


def _strict_nonnegative_int(value, field: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ValueError(f"{field} must be a non-negative integer")
    return value


def _strict_score(score, total) -> tuple[int, int]:
    score = _strict_nonnegative_int(score, "score")
    total = _strict_nonnegative_int(total, "total")
    if total < 1 or total > 100:
        raise ValueError("total must be between 1 and 100")
    if score > total:
        raise ValueError("score cannot exceed total")
    return score, total


def _strict_level_key(level_key) -> str:
    if not isinstance(level_key, str) or level_key not in database.POINTS_PER_QUESTION:
        raise ValueError("unsupported level_key for durable result")
    return level_key


def _validate_result_semantics(
    *,
    level_key: str,
    total: int,
    score_multiplier: float,
    max_streak: int,
    challenge_mode: str | None,
    quiz_mode: str | None,
) -> None:
    if max_streak > total:
        raise ValueError("max_streak cannot exceed total")
    if score_multiplier <= 0 or score_multiplier > 2.0:
        raise ValueError("score_multiplier must be greater than 0 and at most 2")
    if quiz_mode is not None and quiz_mode not in _QUIZ_MODES:
        raise ValueError(f"unsupported quiz_mode: {quiz_mode}")
    if challenge_mode is None:
        if level_key in _CHALLENGE_MODES:
            raise ValueError("Challenge level_key requires challenge_mode")
        return
    if challenge_mode not in _CHALLENGE_MODES:
        raise ValueError(f"unsupported challenge mode: {challenge_mode}")
    if level_key != challenge_mode:
        raise ValueError("Challenge level_key must match challenge_mode")
    if quiz_mode is not None:
        raise ValueError("Challenge result cannot carry normal quiz_mode")
    if score_multiplier != 1.0:
        raise ValueError("Challenge result multiplier must be 1.0")


def _persisted_nonnegative_int(entry: dict, field: str) -> int:
    if field not in entry:
        return 0
    value = entry[field]
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise LegacyResultStoreUnavailable(f"{field} has invalid persisted counter")
    return value


def _ensure_user(user_id: int, username: str, first_name: str) -> dict:
    collection = _users()
    uid = database._uid(user_id)
    try:
        entry = collection.find_one({"_id": uid})
        if entry is None:
            database.init_user_stats(user_id, username or "", first_name or "Пользователь")
            entry = collection.find_one({"_id": uid})
        if entry is None:
            raise LegacyResultStoreUnavailable("user stats document could not be initialized")
        return entry
    except LegacyResultStoreUnavailable:
        raise
    except PyMongoError as exc:
        raise LegacyResultStoreUnavailable("user stats lookup failed") from exc


def stored_day(entry: dict, field: str) -> str | None:
    value = entry.get(field, "")
    if value in (None, ""):
        return None
    if not isinstance(value, str):
        raise LegacyResultStoreUnavailable(f"{field} has invalid persisted type")
    try:
        datetime.strptime(value, "%Y-%m-%d")
    except ValueError as exc:
        raise LegacyResultStoreUnavailable(f"{field} has invalid persisted date") from exc
    return value


def assert_result_chronology(entry: dict, today: str, challenge_mode: str | None) -> None:
    """Never rewind streak state when a pre-base crash is recovered late.

    A completed session may be recovered after another calendar day has already
    been recorded for the user. Replaying that old result into mutable streak
    fields would move ``*_last_date`` backwards and make the following streak
    calculation incorrect. Such out-of-order evidence remains retryable/manual
    instead of corrupting newer durable state.
    """
    daily_last = stored_day(entry, "daily_activity_last")
    if daily_last is not None and daily_last > today:
        raise LegacyResultStoreUnavailable(
            "result completion day predates newer daily activity state"
        )
    if challenge_mode in _CHALLENGE_MODES:
        challenge_last = stored_day(entry, "challenge_streak_last_date")
        if challenge_last is not None and challenge_last > today:
            raise LegacyResultStoreUnavailable(
                "result completion day predates newer Challenge streak state"
            )


def _daily_activity_fields(entry: dict, today: str) -> dict:
    last_activity = entry.get("daily_activity_last", "")
    if last_activity == today:
        return {}
    previous = _persisted_nonnegative_int(entry, "daily_activity_streak")
    if not last_activity:
        streak = 1
    else:
        delta = (
            datetime.strptime(today, "%Y-%m-%d")
            - datetime.strptime(last_activity, "%Y-%m-%d")
        ).days
        streak = previous + 1 if delta == 1 else 1
    return {"daily_activity_streak": streak, "daily_activity_last": today}


def _challenge_streak_fields(entry: dict, today: str, mode: str | None, score: int) -> dict:
    if mode not in _CHALLENGE_MODES:
        return {}
    last = entry.get("challenge_streak_last_date", "")
    current = _persisted_nonnegative_int(entry, "challenge_streak_count")
    if score >= 18:
        if not last:
            streak = 1
        else:
            delta = (
                datetime.strptime(today, "%Y-%m-%d")
                - datetime.strptime(last, "%Y-%m-%d")
            ).days
            if delta == 1:
                streak = current + 1
            elif delta == 0:
                streak = current
            else:
                streak = 1
        return {"challenge_streak_count": streak, "challenge_streak_last_date": today}
    if last != today:
        return {"challenge_streak_count": 0, "challenge_streak_last_date": today}
    return {}


def _cas_expected(entry: dict, field: str):
    """Build an exact optimistic-CAS predicate, including legacy missing fields."""
    if field in entry:
        return entry[field]
    return {"$exists": False}


def _post_result_achievement_state(
    entry: dict,
    *,
    daily_fields: dict,
    challenge_fields: dict,
    is_perfect: bool,
    max_streak: int,
) -> dict:
    total_tests = _persisted_nonnegative_int(entry, "total_tests")
    perfect_count = _persisted_nonnegative_int(entry, "perfect_count")
    max_streak_ever = _persisted_nonnegative_int(entry, "max_streak_ever")
    daily_streak = _persisted_nonnegative_int(entry, "daily_activity_streak")
    challenge_streak = _persisted_nonnegative_int(entry, "challenge_streak_count")
    return {
        "total_tests": total_tests + 1,
        "perfect_count": perfect_count + (1 if is_perfect else 0),
        "max_streak_ever": max(max_streak_ever, max_streak),
        "daily_activity_streak": max(
            0,
            int(daily_fields.get("daily_activity_streak", daily_streak) or 0),
        ),
        "challenge_streak_count": max(
            0,
            int(challenge_fields.get("challenge_streak_count", challenge_streak) or 0),
        ),
    }


def apply_base_result_once(
    *,
    result_id: str,
    user_id: int,
    username: str,
    first_name: str,
    level_key: str,
    score: int,
    total: int,
    time_seconds: float,
    score_multiplier: float = 1.0,
    max_streak: int = 0,
    challenge_mode: str | None = None,
    quiz_mode: str | None = None,
    fastest_answer: float | None = None,
    completed_at: str | datetime | float | int | None = None,
) -> dict:
    """Apply counters once and reserve this result's bonus ownership once.

    Distinct results for the same user are serialized with optimistic CAS on
    ``total_tests`` plus any streak state read before the update. The first
    normal result of a day, or first Challenge result for a mode/day, also
    reserves a stable owner marker in this same atomic update. A later result
    can therefore never win the bonus merely because an earlier process died
    between base scoring and the bonus stage.

    Live results omit ``completed_at`` and use write-time UTC. Restart recovery
    passes the final persisted answer timestamp so daily/weekly economics stay
    attached to the day/week in which the quiz actually ended. Result semantics
    are validated before the first user-document read so legacy fallback/clamp
    helpers can never turn corrupt evidence into a different durable result.
    """
    result_id = _normalize_result_id(result_id)
    level_key = _strict_level_key(level_key)
    score, total = _strict_score(score, total)
    time_seconds = _finite_nonnegative_float(time_seconds, "time_seconds")
    score_multiplier = _finite_nonnegative_float(score_multiplier, "score_multiplier")
    max_streak = _strict_nonnegative_int(max_streak, "max_streak")
    if fastest_answer is not None:
        fastest_answer = _finite_nonnegative_float(fastest_answer, "fastest_answer")
    _validate_result_semantics(
        level_key=level_key,
        total=total,
        score_multiplier=score_multiplier,
        max_streak=max_streak,
        challenge_mode=challenge_mode,
        quiz_mode=quiz_mode,
    )

    collection = _users()
    uid = database._uid(user_id)
    write_now = _naive_utc(database._now_utc())
    if completed_at is None:
        result_completed = write_now
    else:
        try:
            result_completed = _parse_completed_at(completed_at)
        except ValueError as exc:
            raise LegacyResultStoreUnavailable(
                "authoritative result completion timestamp is invalid"
            ) from exc
        if result_completed > write_now:
            raise LegacyResultStoreUnavailable(
                "authoritative result completion timestamp is in the future"
            )
    completed_at_iso = result_completed.isoformat()
    today = result_completed.strftime("%Y-%m-%d")
    receipt_path = _receipt_path(result_id)
    result_owner = _receipt_digest(result_id)
    bonus_owner_path = result_bonus_owner_path(today, challenge_mode)

    ppq = database.POINTS_PER_QUESTION[level_key]
    earned_base = round(score * ppq * score_multiplier)
    is_perfect = score == total
    durable_result = {
        "level_key": level_key,
        "score": score,
        "total": total,
        "time_seconds": time_seconds,
        "score_multiplier": score_multiplier,
        "max_streak": max_streak,
        "challenge_mode": challenge_mode,
        "quiz_mode": quiz_mode,
        "fastest_answer": fastest_answer,
        "earned_base": earned_base,
    }

    try:
        entry = _ensure_user(user_id, username, first_name)
        for _attempt in range(_BASE_CAS_RETRIES):
            assert_result_chronology(entry, today, challenge_mode)
            daily_fields = _daily_activity_fields(entry, today)
            challenge_fields = _challenge_streak_fields(entry, today, challenge_mode, score)
            achievement_state = _post_result_achievement_state(
                entry,
                daily_fields=daily_fields,
                challenge_fields=challenge_fields,
                is_perfect=is_perfect,
                max_streak=max_streak,
            )
            receipt_snapshot = {
                "completed_at": completed_at_iso,
                "daily_streak": achievement_state["daily_activity_streak"],
                "challenge_streak": achievement_state["challenge_streak_count"],
                "result": durable_result,
                "achievement_state": achievement_state,
            }

            inc = {
                "total_tests": 1,
                "total_questions_answered": total,
                "total_correct_answers": score,
                "total_time_spent": time_seconds,
                "total_points": earned_base,
                f"{level_key}_attempts": 1,
                f"{level_key}_correct": score,
                f"{level_key}_total": total,
            }
            if is_perfect:
                inc["perfect_count"] = 1

            set_fields = {
                "username": username or "",
                "first_name": first_name or "Пользователь",
                "last_activity": write_now,
                receipt_path: receipt_snapshot,
                **daily_fields,
                **challenge_fields,
            }
            if is_perfect:
                set_fields["last_perfect_date"] = today

            query = {
                "_id": uid,
                receipt_path: {"$exists": False},
                "total_tests": _cas_expected(entry, "total_tests"),
            }
            if daily_fields:
                query["daily_activity_last"] = _cas_expected(entry, "daily_activity_last")
            if challenge_fields:
                query["challenge_streak_last_date"] = _cas_expected(
                    entry, "challenge_streak_last_date"
                )

            _owner_value, owner_exists = entry_field(entry, bonus_owner_path)
            if not owner_exists:
                query[bonus_owner_path] = {"$exists": False}
                set_fields[bonus_owner_path] = result_owner

            after = collection.find_one_and_update(
                query,
                {
                    "$inc": inc,
                    "$set": set_fields,
                    "$max": {
                        f"{level_key}_best_score": score,
                        "max_streak_ever": max_streak,
                    },
                },
                return_document=ReturnDocument.AFTER,
            )
            if after is not None:
                return {
                    "applied": True,
                    "earned_base": earned_base,
                    "completed_at": completed_at_iso,
                    "receipt": receipt_snapshot,
                    "result": durable_result,
                    "user": after,
                }

            existing = collection.find_one({"_id": uid, receipt_path: {"$exists": True}})
            if existing:
                durable_receipt = _receipt_snapshot(existing, result_id)
                if not durable_receipt.get("completed_at"):
                    raise LegacyResultStoreUnavailable("base result receipt timestamp is invalid")
                stored_result = durable_receipt.get("result") or durable_result
                return {
                    "applied": False,
                    "earned_base": int(stored_result.get("earned_base", earned_base) or 0),
                    "completed_at": durable_receipt["completed_at"],
                    "receipt": durable_receipt,
                    "result": stored_result,
                    "user": existing,
                }

            entry = collection.find_one({"_id": uid})
            if entry is None:
                raise LegacyResultStoreUnavailable("user stats document disappeared during result CAS")

        raise LegacyResultStoreUnavailable("base result CAS retry budget exhausted")
    except LegacyResultStoreUnavailable:
        raise
    except PyMongoError as exc:
        raise LegacyResultStoreUnavailable("base result write failed") from exc


def claim_achievement_once(
    user_id: int,
    achievement_key: str,
    *,
    reward: int = 0,
    awarded_at: str | None = None,
) -> bool:
    if (
        not isinstance(achievement_key, str)
        or not achievement_key
        or "." in achievement_key
        or achievement_key.startswith("$")
    ):
        raise ValueError("unsafe achievement key")
    collection = _users()
    uid = database._uid(user_id)
    achievement_path = f"achievements.{achievement_key}"
    awarded_at = awarded_at or datetime.now().strftime("%d.%m.%Y")
    update: dict = {"$set": {achievement_path: awarded_at}}
    reward = max(0, int(reward))
    if reward:
        update["$inc"] = {"total_points": reward}
    try:
        result = collection.update_one(
            {"_id": uid, achievement_path: {"$exists": False}},
            update,
        )
        if result.modified_count == 1:
            return True

        existing = collection.find_one({"_id": uid}, {achievement_path: 1})
        if existing is None:
            raise LegacyResultStoreUnavailable(
                "achievement user document disappeared before claim confirmation"
            )
        achievements = existing.get("achievements", {})
        if isinstance(achievements, dict) and achievement_key in achievements:
            return False
        raise LegacyResultStoreUnavailable(
            "achievement claim was not persisted and no prior claim exists"
        )
    except LegacyResultStoreUnavailable:
        raise
    except PyMongoError as exc:
        raise LegacyResultStoreUnavailable("achievement claim failed") from exc


def _weekly_is_at_least(doc: dict, *, score: int, time_seconds: float) -> bool:
    try:
        current_score = int(doc.get("best_score", 0) or 0)
        current_time = _finite_nonnegative_float(
            doc.get("best_time", 999999) or 999999,
            "weekly best_time",
        )
    except (TypeError, ValueError) as exc:
        raise LegacyResultStoreUnavailable("weekly result document is invalid") from exc
    if current_score > score:
        return True
    if current_score < score:
        return False
    return current_time <= time_seconds


def sync_weekly_best(
    *,
    user_id: int,
    username: str,
    first_name: str,
    mode: str,
    score: int,
    time_seconds: float,
    week_id: str,
) -> None:
    if mode not in _CHALLENGE_MODES:
        raise ValueError(f"unsupported challenge mode: {mode}")
    collection = _weekly()
    score, _ = _strict_score(score, 20)
    time_seconds = _finite_nonnegative_float(time_seconds, "weekly time_seconds")
    doc_id = f"{week_id}_{mode}_{user_id}"
    now = database._now_utc()
    replacement = {
        "week_id": week_id,
        "mode": mode,
        "user_id": database._uid(user_id),
        "username": username or "",
        "first_name": first_name or "Пользователь",
        "best_score": score,
        "best_time": time_seconds,
        "updated_at": now.isoformat(),
        "updated_at_dt": now,
    }
    try:
        existing = collection.find_one({"_id": doc_id})
        if existing is None:
            try:
                collection.insert_one({"_id": doc_id, **replacement})
                return
            except DuplicateKeyError:
                existing = collection.find_one({"_id": doc_id})
        if existing is None:
            raise LegacyResultStoreUnavailable("weekly result document disappeared")
        if _weekly_is_at_least(existing, score=score, time_seconds=time_seconds):
            return

        write = collection.update_one(
            {
                "_id": doc_id,
                "$or": [
                    {"best_score": {"$lt": score}},
                    {"best_score": score, "best_time": {"$gt": time_seconds}},
                ],
            },
            {"$set": replacement},
        )
        if write.modified_count == 1:
            return

        refreshed = collection.find_one({"_id": doc_id})
        if refreshed is not None and _weekly_is_at_least(
            refreshed,
            score=score,
            time_seconds=time_seconds,
        ):
            return
        raise LegacyResultStoreUnavailable(
            "weekly best update was not persisted and no better result exists"
        )
    except LegacyResultStoreUnavailable:
        raise
    except PyMongoError as exc:
        raise LegacyResultStoreUnavailable("weekly leaderboard sync failed") from exc
