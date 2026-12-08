"""Crash-safe, idempotent persistence for Mini App aggregate results.

A receipt is written into the same MongoDB user document and in the same atomic
update as points/attempts. If the process dies before the quiz session is marked
finished, a retry sees the receipt and returns the already-applied result.
Receipts are retained beyond the normal session TTL and are pruned lazily only
when their source session is gone or terminal, so recoverable finalizations keep
an exactly-once receipt for as long as they need it.

Scoring results are additionally serialized by an optimistic CAS on the durable
``total_tests`` counter. That counter is shared with the legacy Telegram result
store, so two distinct Mini App result IDs (or a Mini App and Telegram result)
cannot both compute daily/Challenge economics from the same stale user snapshot.
Learning-only results intentionally do not participate in that scoring CAS: they
atomically update progress counters only and carry strict zero-economics receipts.
"""
from __future__ import annotations

import hashlib
import logging
import math
import re
from datetime import UTC, datetime, timedelta

from pymongo.errors import DuplicateKeyError

from questions.pool_policy import is_non_scoring_learning_pool

logger = logging.getLogger(__name__)


def _log_result_store_failure(
    operation: str,
    exc: BaseException,
    *,
    level: int = logging.WARNING,
) -> None:
    logger.log(level, "%s (%s)", operation, type(exc).__name__)


_RESULT_ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,64}$")
_RECEIPT_RETENTION = timedelta(hours=24)
_TERMINAL_SESSION_STATUSES = frozenset({"finished", "abandoned"})
_RESULT_CAS_RETRIES = 8


def _now_utc_naive() -> datetime:
    """UTC timestamp matching the repository's existing naive-UTC Mongo model."""
    return datetime.now(UTC).replace(tzinfo=None)


def _today_utc() -> str:
    return _now_utc_naive().strftime("%Y-%m-%d")


def _week_id_utc(moment: datetime | None = None) -> str:
    iso = (moment or _now_utc_naive()).date().isocalendar()
    return f"{iso.year}-W{iso.week:02d}"


def _result_completed_at(completed_at: datetime | None) -> datetime:
    now = _now_utc_naive()
    if completed_at is None:
        return now
    if not isinstance(completed_at, datetime):
        raise ValueError("invalid result completion timestamp")
    if completed_at.tzinfo is not None:
        completed_at = completed_at.astimezone(UTC).replace(tzinfo=None)
    if completed_at > now:
        raise ValueError("result completion timestamp is in the future")
    return completed_at


def _bonus_reservation(
    entry: dict, *, result_id: str, today: str, mode: str | None,
) -> tuple[bool, dict, dict]:
    """Use the same first-result owner as Telegram in the aggregate CAS."""
    from legacy_result_store import (
        assert_result_chronology, entry_field, result_bonus_owner_path, stored_day,
    )

    assert_result_chronology(entry, today, mode)
    date_field = f"{mode}_last_bonus_date" if mode else "last_daily_bonus"
    last_bonus = stored_day(entry, date_field)
    if last_bonus is not None and last_bonus > today:
        raise RuntimeError("result completion day predates newer bonus state")
    if mode is None:
        last_perfect = stored_day(entry, "last_perfect_date")
        if last_perfect is not None and last_perfect > today:
            raise RuntimeError("result completion day predates newer perfect result")
    path = result_bonus_owner_path(today, mode)
    _, exists = entry_field(entry, path)
    if exists:
        return False, {}, {}
    # Namespace Mini App owners so the independent result ID spaces cannot alias.
    owner = hashlib.sha256(f"miniapp:{result_id}".encode("utf-8")).hexdigest()
    return last_bonus != today, {path: {"$exists": False}}, {path: owner}


def _receipt_week_id(receipt: dict) -> str:
    stored = str(receipt.get("week_id") or "").strip()
    if stored:
        return stored
    applied_at = receipt.get("applied_at")
    if isinstance(applied_at, datetime):
        return _week_id_utc(applied_at)
    return _week_id_utc()


def _receipt_field(result_id: str) -> str:
    if not _RESULT_ID_RE.fullmatch(result_id or ""):
        raise ValueError("invalid Mini App result id")
    return f"miniapp_result_receipts.{result_id}"


def _receipt_from(entry: dict | None, result_id: str) -> dict | None:
    receipts = (entry or {}).get("miniapp_result_receipts") or {}
    receipt = receipts.get(result_id) if isinstance(receipts, dict) else None
    return dict(receipt) if isinstance(receipt, dict) else None


def _validated_learning_receipt(
    receipt: object,
    *,
    level_key: str,
    score: int,
    total: int,
) -> dict | None:
    """Validate one learning receipt against its durable attempt identity.

    Legacy safe receipts created before score/total were persisted remain
    replay-compatible. New receipts bind the result id to course/score/total and
    fail closed on any mismatched replay or non-zero scoring side effect.
    """
    if not isinstance(receipt, dict):
        return None
    if receipt.get("kind") != "learning" or receipt.get("level_key") != level_key:
        return None
    if receipt.get("points") != 0 or receipt.get("daily_bonus") != 0:
        return None
    if receipt.get("new_achievements") != []:
        return None

    has_score = "score" in receipt
    has_total = "total" in receipt
    if has_score != has_total:
        return None
    if has_score and (receipt.get("score") != score or receipt.get("total") != total):
        return None
    return dict(receipt)


def _cas_expected(entry: dict, field: str):
    if field in entry:
        return entry[field]
    return {"$exists": False}


def _acknowledged(result) -> bool:
    """Treat lightweight test doubles as acknowledged, but reject explicit w=0."""
    return getattr(result, "acknowledged", True) is True


def _user_collection():
    import database

    return database.collection


def _weekly_is_at_least(doc: dict, *, score: int, time_seconds: float) -> bool:
    current_score = int(doc.get("best_score", -1))
    current_time = float(doc.get("best_time", float("inf")))
    return current_score > score or (
        current_score == score and current_time <= time_seconds
    )


def _sync_weekly_challenge_result(
    *,
    user_id: int,
    username: str,
    first_name: str,
    mode: str,
    score: int,
    time_seconds: float,
    week_id: str | None = None,
) -> None:
    """Idempotently and monotonically sync a Challenge weekly best.

    The user aggregate receipt is already durable before this projection is
    attempted. A failure therefore propagates and the finalizer remains
    recoverable; replay retries only this monotonic projection without applying
    aggregate points twice.
    """
    import database

    weekly = getattr(database, "weekly_lb_collection", None)
    if weekly is None:
        raise RuntimeError("weekly leaderboard collection is unavailable")

    resolved_week_id = str(week_id or _week_id_utc())
    doc_id = f"{resolved_week_id}_{mode}_{user_id}"
    score = int(score)
    time_seconds = max(0.0, float(time_seconds))
    now = _now_utc_naive()
    replacement = {
        "week_id": resolved_week_id,
        "mode": mode,
        "user_id": str(user_id),
        "username": username or "",
        "first_name": first_name or "Пользователь",
        "best_score": score,
        "best_time": time_seconds,
        "updated_at": now.isoformat(),
        "updated_at_dt": now,
    }

    existing = weekly.find_one({"_id": doc_id})
    if existing is None:
        try:
            inserted = weekly.insert_one({"_id": doc_id, **replacement})
            if not _acknowledged(inserted):
                raise RuntimeError("weekly leaderboard insert was not acknowledged")
            return
        except DuplicateKeyError:
            existing = weekly.find_one({"_id": doc_id})

    if existing is None:
        raise RuntimeError("weekly leaderboard document disappeared after insert race")
    if _weekly_is_at_least(existing, score=score, time_seconds=time_seconds):
        return

    write = weekly.update_one(
        {
            "_id": doc_id,
            "$or": [
                {"best_score": {"$lt": score}},
                {"best_score": score, "best_time": {"$gt": time_seconds}},
            ],
        },
        {"$set": replacement},
    )
    if not _acknowledged(write):
        raise RuntimeError("weekly leaderboard update was not acknowledged")
    if getattr(write, "modified_count", 0) == 1:
        return

    refreshed = weekly.find_one({"_id": doc_id})
    if refreshed is not None and _weekly_is_at_least(
        refreshed,
        score=score,
        time_seconds=time_seconds,
    ):
        return
    raise RuntimeError("weekly leaderboard best could not be persisted monotonically")


def _prune_old_receipts(user_id: int) -> None:
    """Remove only old receipts whose source session can no longer be recovered."""
    import database

    collection = database.collection
    db = getattr(database, "db", None)
    if collection is None or db is None:
        return

    try:
        entry = collection.find_one({"_id": str(user_id)}) or {}
        receipts = entry.get("miniapp_result_receipts") or {}
        if not isinstance(receipts, dict):
            return

        cutoff = _now_utc_naive() - _RECEIPT_RETENTION
        sessions = db["miniapp_sessions"]
        stale: list[str] = []
        for result_id, receipt in receipts.items():
            applied_at = receipt.get("applied_at") if isinstance(receipt, dict) else None
            if not isinstance(applied_at, datetime) or applied_at >= cutoff:
                continue

            session = sessions.find_one(
                {"_id": result_id, "user_id": str(user_id)},
                {"status": 1},
            )
            if session is None or session.get("status") in _TERMINAL_SESSION_STATUSES:
                stale.append(result_id)

        if stale:
            cleanup = collection.update_one(
                {"_id": str(user_id)},
                {"$unset": {_receipt_field(result_id): "" for result_id in stale}},
            )
            if not _acknowledged(cleanup):
                logger.warning("Mini App receipt pruning write was not acknowledged")
    except Exception as exc:
        _log_result_store_failure("could not safely prune old Mini App result receipts", exc)


def _persist_once(
    user_id: int,
    result_id: str,
    update: dict,
    receipt: dict,
    *,
    expected: dict | None = None,
) -> dict | None:
    collection = _user_collection()
    if collection is None:
        return None

    uid = str(user_id)
    field = _receipt_field(result_id)
    stored_receipt = dict(receipt)
    stored_receipt["applied_at"] = _now_utc_naive()
    update.setdefault("$set", {})[field] = stored_receipt
    query = {"_id": uid, field: {"$exists": False}}
    if expected:
        query.update(expected)
    try:
        result = collection.update_one(query, update, upsert=False)
        if not _acknowledged(result):
            logger.error("Mini App result write was not acknowledged")
            return None
        if getattr(result, "modified_count", 0) == 1:
            _prune_old_receipts(user_id)
            return dict(stored_receipt)

        existing = _receipt_from(collection.find_one({"_id": uid}), result_id)
        if existing is not None:
            _prune_old_receipts(user_id)
        return existing
    except Exception as exc:
        _log_result_store_failure(
            "failed to persist Mini App result receipt",
            exc,
            level=logging.ERROR,
        )
        return None


def _apply_learning_result_once(
    *,
    user_id: int,
    result_id: str,
    username: str,
    first_name: str,
    level_key: str,
    score: int,
    total: int,
) -> dict | None:
    """Persist progress-only learning state with a strict idempotency receipt."""
    collection = _user_collection()
    if collection is None:
        return None

    total = max(1, int(total))
    score = max(0, min(int(score), total))
    uid = str(user_id)
    existing = collection.find_one({"_id": uid})
    if not existing:
        return None
    prior_receipt = _receipt_from(existing, result_id)
    if prior_receipt is not None:
        validated = _validated_learning_receipt(
            prior_receipt,
            level_key=level_key,
            score=score,
            total=total,
        )
        if validated is None:
            logger.warning("Mini App learning receipt does not match durable result")
        return validated

    receipt = {
        "points": 0,
        "daily_bonus": 0,
        "new_achievements": [],
        "kind": "learning",
        "level_key": level_key,
        "score": score,
        "total": total,
    }
    update = {
        "$inc": {
            f"{level_key}_attempts": 1,
            f"{level_key}_correct": score,
            f"{level_key}_total": total,
        },
        "$set": {
            "username": username or "",
            "first_name": first_name or "Пользователь",
            "last_activity": _now_utc_naive(),
        },
        "$max": {f"{level_key}_best_score": score},
    }
    stored = _persist_once(user_id, result_id, update, receipt)
    if stored is None:
        return None
    validated = _validated_learning_receipt(
        stored,
        level_key=level_key,
        score=score,
        total=total,
    )
    if validated is None:
        logger.warning("Mini App learning receipt changed during persistence")
    return validated


def apply_regular_result_once(
    *,
    user_id: int,
    result_id: str,
    username: str,
    first_name: str,
    level_key: str,
    score: int,
    total: int,
    time_seconds: float,
    score_multiplier: float,
    is_perfect: bool,
    max_streak: int,
    completed_at: datetime | None = None,
) -> dict | None:
    """Atomically apply a normal Mini App result under canonical pool policy."""
    import database

    collection = database.collection
    if collection is None:
        return None
    if is_non_scoring_learning_pool(level_key):
        return _apply_learning_result_once(
            user_id=user_id,
            result_id=result_id,
            username=username,
            first_name=first_name,
            level_key=level_key,
            score=score,
            total=total,
        )
    if level_key not in database.ALL_LEVEL_KEYS:
        return None

    score = max(0, min(int(score), int(total)))
    total = max(1, int(total))
    multiplier = max(0.0, float(score_multiplier))
    uid = str(user_id)
    completed = _result_completed_at(completed_at)
    today = completed.strftime("%Y-%m-%d")

    for _attempt in range(_RESULT_CAS_RETRIES):
        existing = collection.find_one({"_id": uid})
        if not existing:
            return None
        prior_receipt = _receipt_from(existing, result_id)
        if prior_receipt:
            return prior_receipt

        eligible, owner_query, owner_set = _bonus_reservation(
            existing, result_id=result_id, today=today, mode=None,
        )
        last_activity = existing.get("daily_activity_last", "")
        daily_streak = int(existing.get("daily_activity_streak", 0))
        if last_activity != today:
            if last_activity:
                try:
                    delta = (
                        datetime.strptime(today, "%Y-%m-%d")
                        - datetime.strptime(last_activity, "%Y-%m-%d")
                    ).days
                    daily_streak = daily_streak + 1 if delta == 1 else 1
                except Exception:
                    daily_streak = 1
            else:
                daily_streak = 1

        bonus = 0
        if eligible:
            bonus = 15 if daily_streak >= 7 else 10 if daily_streak >= 3 else 5

        ppq = database.POINTS_PER_QUESTION.get(level_key, 1)
        base_points = round(score * ppq * multiplier)
        awarded_points = base_points + bonus
        receipt = {
            "points": awarded_points,
            "daily_bonus": bonus,
            "new_achievements": [],
            "kind": "regular",
            "level_key": level_key,
            "completed_at": completed.isoformat(),
        }

        set_fields = {
            "username": username or "",
            "first_name": first_name or "Пользователь",
            "last_activity": _now_utc_naive(),
            **owner_set,
        }
        if last_activity != today:
            set_fields["daily_activity_streak"] = daily_streak
            set_fields["daily_activity_last"] = today
        if bonus:
            set_fields["last_daily_bonus"] = today
        if is_perfect:
            set_fields["last_perfect_date"] = today

        inc_fields = {
            "total_tests": 1,
            "total_questions_answered": total,
            "total_correct_answers": score,
            "total_time_spent": max(0.0, float(time_seconds)),
            "total_points": awarded_points,
            f"{level_key}_attempts": 1,
            f"{level_key}_correct": score,
            f"{level_key}_total": total,
        }
        if is_perfect:
            inc_fields["perfect_count"] = 1

        update = {
            "$inc": inc_fields,
            "$set": set_fields,
            "$max": {
                f"{level_key}_best_score": score,
                "max_streak_ever": max(0, int(max_streak)),
            },
        }
        stored = _persist_once(
            user_id,
            result_id,
            update,
            receipt,
            expected={"total_tests": _cas_expected(existing, "total_tests"), **owner_query},
        )
        if stored is not None:
            return stored

    logger.error("Mini App regular result CAS retry budget exhausted")
    return None


def _validated_challenge_projection(
    receipt: dict, *, mode: str, score: int, total: int, time_seconds: float,
) -> float:
    """Bind weekly projection to the receipt; preserve pre-snapshot receipts."""
    if receipt.get("kind") != "challenge" or receipt.get("level_key") != mode:
        raise RuntimeError("Challenge receipt identity mismatch")
    fields = {"score", "total", "time_seconds"}
    present = fields.intersection(receipt)
    if not present:
        # Historical receipts predate the durable score/time snapshot.
        return time_seconds
    if present != fields:
        raise RuntimeError("Challenge receipt snapshot is incomplete")
    if (
        type(receipt["score"]) is not int
        or type(receipt["total"]) is not int
        or receipt["score"] != score
        or receipt["total"] != total
    ):
        raise RuntimeError("Challenge receipt score or total mismatch")
    elapsed = receipt["time_seconds"]
    if (
        isinstance(elapsed, bool)
        or not isinstance(elapsed, (int, float))
        or not math.isfinite(elapsed)
        or elapsed < 0
    ):
        raise RuntimeError("Challenge receipt duration is invalid")
    return float(elapsed)


def apply_challenge_result_once(
    *,
    user_id: int,
    result_id: str,
    username: str,
    first_name: str,
    mode: str,
    score: int,
    total: int,
    time_seconds: float,
    completed_at: datetime | None = None,
) -> dict | None:
    """Atomically apply Challenge aggregates and ensure monotonic weekly sync."""
    import database

    collection = database.collection
    if collection is None or mode not in {"random20", "hardcore20"}:
        return None

    score = max(0, min(int(score), int(total)))
    total = max(1, int(total))
    if (
        isinstance(time_seconds, bool)
        or not isinstance(time_seconds, (int, float))
        or not math.isfinite(time_seconds)
        or time_seconds < 0
    ):
        raise ValueError("invalid Challenge duration")
    time_seconds = float(time_seconds)
    uid = str(user_id)
    completed = _result_completed_at(completed_at)
    today = completed.strftime("%Y-%m-%d")
    week_id = _week_id_utc(completed)

    for _attempt in range(_RESULT_CAS_RETRIES):
        existing = collection.find_one({"_id": uid})
        if not existing:
            return None
        prior_receipt = _receipt_from(existing, result_id)
        if prior_receipt:
            projection_time = _validated_challenge_projection(
                prior_receipt, mode=mode, score=score, total=total,
                time_seconds=time_seconds,
            )
            _sync_weekly_challenge_result(
                user_id=user_id,
                username=username,
                first_name=first_name,
                mode=mode,
                score=score,
                time_seconds=projection_time,
                week_id=_receipt_week_id(prior_receipt),
            )
            return prior_receipt

        eligible, owner_query, owner_set = _bonus_reservation(
            existing, result_id=result_id, today=today, mode=mode,
        )
        bonus = database.compute_bonus(score, mode, eligible)
        base_points = score * database.POINTS_PER_QUESTION.get(mode, 1)
        awarded_points = base_points + bonus

        achievements = existing.get("achievements") or {}
        if not isinstance(achievements, dict):
            achievements = {}
        new_achievements: list[str] = []
        set_fields = {
            "username": username or "",
            "first_name": first_name or "Пользователь",
            "last_activity": _now_utc_naive(),
            **owner_set,
        }
        if eligible:
            set_fields[f"{mode}_last_bonus_date"] = today

        streak_last = existing.get("challenge_streak_last_date", "")
        if score >= 18:
            streak_count = int(existing.get("challenge_streak_count", 0))
            if not streak_last:
                streak_count = 1
            else:
                try:
                    delta = (
                        datetime.strptime(today, "%Y-%m-%d")
                        - datetime.strptime(streak_last, "%Y-%m-%d")
                    ).days
                    if delta == 1:
                        streak_count += 1
                    elif delta != 0:
                        streak_count = 1
                except Exception:
                    streak_count = 1
            set_fields["challenge_streak_count"] = streak_count
            set_fields["challenge_streak_last_date"] = today
            if streak_count >= 3 and "streak_3" not in achievements:
                set_fields["achievements.streak_3"] = today
                new_achievements.append("🔥 3-дневная серия 18+ — разблокировано!")
        elif streak_last != today:
            set_fields["challenge_streak_count"] = 0
            set_fields["challenge_streak_last_date"] = today

        if score == 20 and "perfect_20" not in achievements:
            set_fields["achievements.perfect_20"] = today
            new_achievements.append("⭐ Perfect 20 — разблокировано!")

        receipt = {
            "points": awarded_points,
            "daily_bonus": bonus,
            "new_achievements": new_achievements,
            "kind": "challenge",
            "level_key": mode,
            "week_id": week_id,
            "completed_at": completed.isoformat(),
            "score": score,
            "total": total,
            "time_seconds": time_seconds,
        }
        update = {
            "$inc": {
                "total_tests": 1,
                "total_questions_answered": total,
                "total_correct_answers": score,
                "total_time_spent": max(0.0, float(time_seconds)),
                "total_points": awarded_points,
                f"{mode}_attempts": 1,
                f"{mode}_correct": score,
                f"{mode}_total": total,
            },
            "$set": set_fields,
            "$max": {f"{mode}_best_score": score},
        }
        stored = _persist_once(
            user_id,
            result_id,
            update,
            receipt,
            expected={"total_tests": _cas_expected(existing, "total_tests"), **owner_query},
        )
        if stored is None:
            continue

        projection_time = _validated_challenge_projection(
            stored, mode=mode, score=score, total=total,
            time_seconds=time_seconds,
        )
        _sync_weekly_challenge_result(
            user_id=user_id,
            username=username,
            first_name=first_name,
            mode=mode,
            score=score,
            time_seconds=projection_time,
            week_id=_receipt_week_id(stored),
        )
        return stored

    logger.error("Mini App Challenge result CAS retry budget exhausted")
    return None
