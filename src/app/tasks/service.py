"""Account-scoped email task and deadline extraction service."""

from __future__ import annotations

import re
from datetime import datetime, timedelta, timezone
from typing import Any

from sqlalchemy import select

from app.db.base import DatabaseManager
from app.db.orm import EmailTaskORM, TaskExtractionCheckpointORM
from app.db.repositories import AccountRepository, EmailRepository
from app.errors import NotFoundError
from app.models.account import new_id, utc_now
from app.models.email import EmailMessage
from app.models.task import (
    EmailTask,
    TaskCreateRequest,
    TaskExtractionStatus,
    TaskPriority,
    TaskStatus,
    TaskUpdateRequest,
)

_MARKETING_RE = re.compile(
    r"\b(?:unsubscribe|view\s+in\s+browser|shop\s+now|claim\s+your|limited\s+time|"
    r"promo\s+code|special\s+offer|discount\s+code|buy\s+now|subscribe\s+today|"
    r"\d+%\s+off|opt[\s-]out)\b",
    re.IGNORECASE,
)

_CANCEL_RE = re.compile(
    r"\b(?:cancell?ed|no\s+longer\s+needed|disregard|called\s+off|withdrawn)\b",
    re.IGNORECASE,
)

_RESCHEDULE_RE = re.compile(
    r"\b(?:rescheduled|moved|postponed|pushed\s+back|updated\s+time)\b",
    re.IGNORECASE,
)

_ACTION_PATTERNS: tuple[tuple[re.Pattern[str], TaskPriority], ...] = (
    (re.compile(r"\b(?:urgent|asap|immediately|eod\s+today)\b", re.IGNORECASE), TaskPriority.URGENT),
    (re.compile(r"\b(?:interview|assessment|coding\s+challenge|technical\s+screen)\b", re.IGNORECASE), TaskPriority.HIGH),
    (re.compile(r"\b(?:approval\s+required|please\s+approve|sign[\s-]?off|deadline|due\s+(?:by|on)|submit\s+by)\b", re.IGNORECASE), TaskPriority.HIGH),
    (re.compile(r"\b(?:please\s+(?:review|submit|send|complete|confirm|reply|schedule|prepare|update)|"
                r"action\s+required|assigned\s+to\s+you|todo|action\s+item|follow[\s-]?up|"
                r"meeting\s+(?:scheduled|invite)|appointment)\b", re.IGNORECASE), TaskPriority.MEDIUM),
)

_ISO_DATE_RE = re.compile(r"\b(\d{4}-\d{2}-\d{2})(?:[T\s](\d{2}:\d{2}))?\b")
_IN_DAYS_RE = re.compile(r"\bin\s+(\d{1,2})\s+days?\b", re.IGNORECASE)
_WEEKDAYS = {
    "monday": 0, "tuesday": 1, "wednesday": 2, "thursday": 3,
    "friday": 4, "saturday": 5, "sunday": 6,
}
_NEXT_WEEKDAY_RE = re.compile(
    r"\b(?:next|by|on|this)\s+(monday|tuesday|wednesday|thursday|friday|saturday|sunday)\b",
    re.IGNORECASE,
)


def _to_task(row: EmailTaskORM) -> EmailTask:
    return EmailTask(
        task_id=row.task_id,
        user_id=row.user_id,
        account_id=row.account_id,
        title=row.title,
        description=row.description,
        due_at=row.due_at,
        due_timezone=row.due_timezone,
        status=TaskStatus(row.status),
        priority=TaskPriority(row.priority),
        source_email_id=row.source_email_id,
        source_thread_id=row.source_thread_id,
        source_evidence=row.source_evidence,
        confidence=row.confidence,
        uncertainty_reason=row.uncertainty_reason,
        dedupe_key=row.dedupe_key,
        created_at=row.created_at,
        updated_at=row.updated_at,
    )


def _to_ckpt(row: TaskExtractionCheckpointORM) -> TaskExtractionStatus:
    return TaskExtractionStatus(
        checkpoint_id=row.checkpoint_id,
        user_id=row.user_id,
        account_id=row.account_id,
        last_processed_email_at=row.last_processed_email_at,
        last_email_id=row.last_email_id,
        processed_count=row.processed_count,
        extracted_count=row.extracted_count,
        skipped_count=row.skipped_count,
        failed_count=row.failed_count,
        status=row.status,
        last_error=row.last_error,
        updated_at=row.updated_at,
    )


def _normalize_dedupe_stem(subject: str) -> str:
    cleaned = re.sub(r"^(?:(?:re|fwd?|aw):\s*)+", "", subject.strip(), flags=re.IGNORECASE)
    cleaned = re.sub(r"[^a-z0-9]+", "_", cleaned.lower()).strip("_")
    return cleaned[:120] or "task"


def _resolve_relative_due(text: str, anchor: datetime) -> tuple[datetime | None, str | None, str | None]:
    """Resolve explicit or relative deadlines using source message sent_at without inventing dates."""
    base = anchor if anchor.tzinfo is not None else anchor.replace(tzinfo=timezone.utc)
    iso = _ISO_DATE_RE.search(text)
    if iso:
        date_part = iso.group(1)
        time_part = iso.group(2) or "17:00"
        try:
            dt = datetime.fromisoformat(f"{date_part}T{time_part}:00").replace(tzinfo=base.tzinfo)
            return dt, "UTC", None
        except ValueError:
            pass

    low = text.lower()
    if "today" in low or "eod" in low:
        return base.replace(hour=17, minute=0, second=0, microsecond=0), "UTC", None
    if "tomorrow" in low:
        return (base + timedelta(days=1)).replace(hour=17, minute=0, second=0, microsecond=0), "UTC", None

    in_days = _IN_DAYS_RE.search(low)
    if in_days:
        days = int(in_days.group(1))
        return (base + timedelta(days=days)).replace(hour=17, minute=0, second=0, microsecond=0), "UTC", None

    wd = _NEXT_WEEKDAY_RE.search(low)
    if wd:
        target = _WEEKDAYS[wd.group(1).lower()]
        delta = (target - base.weekday()) % 7
        if delta == 0:
            delta = 7
        return (base + timedelta(days=delta)).replace(hour=17, minute=0, second=0, microsecond=0), "UTC", None

    return None, None, "No explicit deadline stated in email"


class TaskExtractionService:
    """Manages incremental task/deadline extraction and account-scoped task CRUD."""

    def __init__(self, db: DatabaseManager) -> None:
        self._db = db
        self._accounts = AccountRepository()
        self._emails = EmailRepository()

    def _require_account(self, user_id: str, account_id: str) -> None:
        with self._db.session() as db:
            if self._accounts.get_scoped(db, user_id=user_id, account_id=account_id) is None:
                raise NotFoundError("Connected account not found in user scope")

    def list_tasks(
        self,
        *,
        user_id: str,
        account_id: str,
        status: TaskStatus | None = None,
        priority: TaskPriority | None = None,
        due_from: datetime | None = None,
        due_to: datetime | None = None,
    ) -> list[EmailTask]:
        self._require_account(user_id, account_id)
        with self._db.session() as db:
            stmt = select(EmailTaskORM).where(
                EmailTaskORM.user_id == user_id,
                EmailTaskORM.account_id == account_id,
            )
            if status is not None:
                stmt = stmt.where(EmailTaskORM.status == status.value)
            if priority is not None:
                stmt = stmt.where(EmailTaskORM.priority == priority.value)
            if due_from is not None:
                stmt = stmt.where(EmailTaskORM.due_at >= due_from)
            if due_to is not None:
                stmt = stmt.where(EmailTaskORM.due_at <= due_to)
            stmt = stmt.order_by(EmailTaskORM.due_at.asc().nulls_last(), EmailTaskORM.updated_at.desc())
            return [_to_task(row) for row in db.execute(stmt).scalars().all()]

    def create_task(self, *, user_id: str, account_id: str, req: TaskCreateRequest) -> EmailTask:
        self._require_account(user_id, account_id)
        now = utc_now()
        dedupe_key = f"manual:{new_id('tk')}"
        with self._db.session() as db:
            row = EmailTaskORM(
                task_id=new_id("task"),
                user_id=user_id,
                account_id=account_id,
                title=req.title.strip(),
                description=req.description.strip(),
                due_at=req.due_at,
                due_timezone=req.due_timezone,
                status=TaskStatus.OPEN.value,
                priority=req.priority.value,
                source_email_id=req.source_email_id,
                source_thread_id=req.source_thread_id,
                source_evidence=req.source_evidence,
                confidence=1.0,
                uncertainty_reason=None,
                dedupe_key=dedupe_key,
                created_at=now,
                updated_at=now,
            )
            db.add(row)
            db.flush()
            return _to_task(row)

    def update_task(
        self, *, user_id: str, account_id: str, task_id: str, req: TaskUpdateRequest
    ) -> EmailTask:
        self._require_account(user_id, account_id)
        with self._db.session() as db:
            row = db.execute(
                select(EmailTaskORM).where(
                    EmailTaskORM.user_id == user_id,
                    EmailTaskORM.account_id == account_id,
                    EmailTaskORM.task_id == task_id,
                )
            ).scalar_one_or_none()
            if row is None:
                raise NotFoundError("Task not found in account scope")
            if req.title is not None:
                row.title = req.title.strip()
            if req.description is not None:
                row.description = req.description.strip()
            if req.due_at is not None:
                row.due_at = req.due_at
            if req.due_timezone is not None:
                row.due_timezone = req.due_timezone
            if req.status is not None:
                row.status = req.status.value
            if req.priority is not None:
                row.priority = req.priority.value
            row.updated_at = utc_now()
            db.flush()
            return _to_task(row)

    def delete_task(self, *, user_id: str, account_id: str, task_id: str) -> bool:
        self._require_account(user_id, account_id)
        with self._db.session() as db:
            row = db.execute(
                select(EmailTaskORM).where(
                    EmailTaskORM.user_id == user_id,
                    EmailTaskORM.account_id == account_id,
                    EmailTaskORM.task_id == task_id,
                )
            ).scalar_one_or_none()
            if row is None:
                return False
            db.delete(row)
            return True

    def get_extraction_status(self, *, user_id: str, account_id: str) -> TaskExtractionStatus:
        self._require_account(user_id, account_id)
        with self._db.session() as db:
            row = db.execute(
                select(TaskExtractionCheckpointORM).where(
                    TaskExtractionCheckpointORM.user_id == user_id,
                    TaskExtractionCheckpointORM.account_id == account_id,
                )
            ).scalar_one_or_none()
            if row is None:
                return TaskExtractionStatus(
                    checkpoint_id="pending",
                    user_id=user_id,
                    account_id=account_id,
                    status="idle",
                )
            return _to_ckpt(row)

    async def extract_incremental(self, *, user_id: str, account_id: str) -> TaskExtractionStatus:
        """Incrementally extract tasks from newly synced emails without re-processing old messages."""
        import asyncio

        return await asyncio.to_thread(
            self._extract_incremental_sync, user_id=user_id, account_id=account_id
        )

    def _extract_incremental_sync(self, *, user_id: str, account_id: str) -> TaskExtractionStatus:
        from app.db.orm import EmailMessageORM

        self._require_account(user_id, account_id)
        with self._db.session() as db:
            ckpt = db.execute(
                select(TaskExtractionCheckpointORM).where(
                    TaskExtractionCheckpointORM.user_id == user_id,
                    TaskExtractionCheckpointORM.account_id == account_id,
                )
            ).scalar_one_or_none()
            if ckpt is None:
                ckpt = TaskExtractionCheckpointORM(
                    checkpoint_id=new_id("tchk"),
                    user_id=user_id,
                    account_id=account_id,
                    status="running",
                    updated_at=utc_now(),
                )
                db.add(ckpt)
                db.flush()
            last_at = ckpt.last_processed_email_at
            last_id = ckpt.last_email_id

            # Filter in SQL and bound batch size so 100+ MB mailboxes never block memory or event loop.
            stmt = select(EmailMessageORM).where(
                EmailMessageORM.user_id == user_id,
                EmailMessageORM.account_id == account_id,
            )
            if last_at is not None:
                stmt = stmt.where(
                    (EmailMessageORM.sent_at > last_at)
                    | (
                        (EmailMessageORM.sent_at == last_at)
                        & (EmailMessageORM.email_id != (last_id or ""))
                    )
                )
            rows = (
                db.execute(
                    stmt.order_by(EmailMessageORM.sent_at.asc(), EmailMessageORM.email_id.asc()).limit(100)
                )
                .scalars()
                .all()
            )
            pending = [EmailMessage.model_validate(r) for r in rows]

            for msg in pending:
                self._process_message(db, user_id=user_id, account_id=account_id, msg=msg, ckpt=ckpt)
                ckpt.last_processed_email_at = msg.sent_at
                ckpt.last_email_id = msg.email_id
                ckpt.processed_count += 1

            ckpt.status = "completed"
            ckpt.updated_at = utc_now()
            db.flush()
            return _to_ckpt(ckpt)

    def _process_message(
        self,
        db: Any,
        *,
        user_id: str,
        account_id: str,
        msg: EmailMessage,
        ckpt: TaskExtractionCheckpointORM,
    ) -> None:
        combined = f"{msg.subject}\n{msg.body_text}"
        # Skip marketing/newsletter CTAs
        if _MARKETING_RE.search(combined) and not re.search(r"\b(?:interview|assessment|assigned\s+to\s+you)\b", combined, re.IGNORECASE):
            ckpt.skipped_count += 1
            return

        dedupe_key = f"thr:{msg.thread_id}:{_normalize_dedupe_stem(msg.subject)}"
        existing = db.execute(
            select(EmailTaskORM).where(
                EmailTaskORM.user_id == user_id,
                EmailTaskORM.account_id == account_id,
                EmailTaskORM.dedupe_key == dedupe_key,
            )
        ).scalar_one_or_none()

        if _CANCEL_RE.search(combined):
            if existing is not None:
                existing.status = TaskStatus.DISMISSED.value
                existing.source_email_id = msg.email_id
                existing.source_evidence = msg.snippet or msg.body_text[:280]
                existing.updated_at = utc_now()
                ckpt.extracted_count += 1
            else:
                ckpt.skipped_count += 1
            return

        if _RESCHEDULE_RE.search(combined) and existing is not None:
            due_at, due_tz, reason = _resolve_relative_due(combined, msg.sent_at)
            if due_at is not None:
                existing.due_at = due_at
                existing.due_timezone = due_tz
                existing.uncertainty_reason = reason
            existing.source_email_id = msg.email_id
            existing.source_evidence = msg.snippet or msg.body_text[:280]
            existing.updated_at = utc_now()
            ckpt.extracted_count += 1
            return

        matched_priority: TaskPriority | None = None
        for pat, prio in _ACTION_PATTERNS:
            if pat.search(combined):
                matched_priority = prio
                break

        if matched_priority is None:
            ckpt.skipped_count += 1
            return

        due_at, due_tz, reason = _resolve_relative_due(combined, msg.sent_at)
        now = utc_now()
        if existing is not None:
            if due_at is not None:
                existing.due_at = due_at
                existing.due_timezone = due_tz
                existing.uncertainty_reason = reason
            existing.priority = matched_priority.value
            existing.source_email_id = msg.email_id
            existing.source_evidence = msg.snippet or msg.body_text[:280]
            existing.updated_at = now
        else:
            title = re.sub(r"^(?:(?:re|fwd?|aw):\s*)+", "", msg.subject.strip(), flags=re.IGNORECASE)[:500] or "Email follow-up"
            db.add(
                EmailTaskORM(
                    task_id=new_id("task"),
                    user_id=user_id,
                    account_id=account_id,
                    title=title,
                    description=msg.body_text[:1000],
                    due_at=due_at,
                    due_timezone=due_tz,
                    status=TaskStatus.OPEN.value,
                    priority=matched_priority.value,
                    source_email_id=msg.email_id,
                    source_thread_id=msg.thread_id,
                    source_evidence=msg.snippet or msg.body_text[:280],
                    confidence=0.85 if due_at is not None else 0.7,
                    uncertainty_reason=reason,
                    dedupe_key=dedupe_key,
                    created_at=now,
                    updated_at=now,
                )
            )
        db.flush()
        ckpt.extracted_count += 1
