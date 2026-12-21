from __future__ import annotations

import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from sqlalchemy import Boolean, Column, DateTime, Float, Integer, String, delete, func, select, text
from sqlalchemy.orm import sessionmaker

from services.application_database import (
    DatabaseBase,
    initialize_application_database,
    resolve_database_url,
)


LEASE_TTL_SECONDS = 30.0
INSTANCE_STALE_SECONDS = 20.0
HEARTBEAT_INTERVAL_SECONDS = 5.0


class ImageAccountRuntimeModel(DatabaseBase):
    __tablename__ = "image_account_runtime"

    management_id = Column(String(64), primary_key=True)
    quota_remaining = Column(Integer, nullable=True)
    quota_unknown = Column(Boolean, nullable=False, default=True)
    quota_unlimited = Column(Boolean, nullable=False, default=False)
    generated_count = Column(Integer, nullable=False, default=0)
    restore_at = Column(String(64), nullable=True)
    updated_at = Column(DateTime(timezone=True), nullable=False)


class ImageAccountSlotLeaseModel(DatabaseBase):
    __tablename__ = "image_account_slot_leases"

    lease_id = Column(String(64), primary_key=True)
    management_id = Column(String(64), nullable=False, index=True)
    instance_id = Column(String(64), nullable=False, index=True)
    expires_at = Column(Float, nullable=False)
    created_at = Column(DateTime(timezone=True), nullable=False)


class ImageRuntimeInstanceModel(DatabaseBase):
    __tablename__ = "image_runtime_instances"

    instance_id = Column(String(64), primary_key=True)
    heartbeat_at = Column(Float, nullable=False)
    updated_at = Column(DateTime(timezone=True), nullable=False)


@dataclass(frozen=True)
class ImageAccountRuntimeState:
    management_id: str
    quota_remaining: int | None
    quota_unknown: bool
    quota_unlimited: bool
    generated_count: int
    restore_at: str | None
    inflight: int


class ImageAccountRuntimeRepository:
    """Cluster-wide image slot leases and quota window counters."""

    def __init__(self, database_url: str | None = None) -> None:
        self.database_url = database_url or resolve_database_url()
        self.engine = initialize_application_database(self.database_url)
        self.Session = sessionmaker(bind=self.engine, expire_on_commit=False)

    def _now(self) -> datetime:
        return datetime.now(timezone.utc)

    def _begin_write(self, session: Any, lock_key: str) -> None:
        if self.engine.dialect.name == "sqlite":
            session.execute(text("BEGIN IMMEDIATE"))
        elif self.engine.dialect.name == "postgresql":
            session.execute(
                text("SELECT pg_advisory_xact_lock(hashtext(:key))"),
                {"key": lock_key},
            )

    def heartbeat(self, instance_id: str) -> None:
        now_epoch = time.time()
        now = self._now()
        session = self.Session()
        try:
            self._begin_write(session, "image_runtime:cluster")
            row = session.get(ImageRuntimeInstanceModel, instance_id)
            if row is None:
                session.add(ImageRuntimeInstanceModel(
                    instance_id=instance_id,
                    heartbeat_at=now_epoch,
                    updated_at=now,
                ))
            else:
                row.heartbeat_at = now_epoch
                row.updated_at = now
            session.query(ImageAccountSlotLeaseModel).filter(
                ImageAccountSlotLeaseModel.instance_id == instance_id
            ).update(
                {ImageAccountSlotLeaseModel.expires_at: now_epoch + LEASE_TTL_SECONDS},
                synchronize_session=False,
            )
            self._reap_locked(session, now_epoch)
            session.commit()
        except Exception:
            session.rollback()
            raise
        finally:
            session.close()

    def release_instance(self, instance_id: str) -> None:
        session = self.Session()
        try:
            self._begin_write(session, "image_runtime:cluster")
            session.execute(
                delete(ImageAccountSlotLeaseModel).where(
                    ImageAccountSlotLeaseModel.instance_id == instance_id
                )
            )
            session.execute(
                delete(ImageRuntimeInstanceModel).where(
                    ImageRuntimeInstanceModel.instance_id == instance_id
                )
            )
            session.commit()
        except Exception:
            session.rollback()
            raise
        finally:
            session.close()

    def _reap_locked(self, session: Any, now_epoch: float) -> None:
        stale_before = now_epoch - INSTANCE_STALE_SECONDS
        stale_instances = [
            row.instance_id
            for row in session.query(ImageRuntimeInstanceModel).filter(
                ImageRuntimeInstanceModel.heartbeat_at < stale_before
            )
        ]
        if stale_instances:
            session.execute(
                delete(ImageAccountSlotLeaseModel).where(
                    ImageAccountSlotLeaseModel.instance_id.in_(stale_instances)
                )
            )
            session.execute(
                delete(ImageRuntimeInstanceModel).where(
                    ImageRuntimeInstanceModel.instance_id.in_(stale_instances)
                )
            )
        session.execute(
            delete(ImageAccountSlotLeaseModel).where(
                ImageAccountSlotLeaseModel.expires_at <= now_epoch
            )
        )

    def seed_quota(
        self,
        management_id: str,
        *,
        quota_remaining: int | None,
        quota_unknown: bool,
        quota_unlimited: bool,
        restore_at: str | None,
    ) -> None:
        management_id = str(management_id or "").strip()
        if not management_id:
            return
        session = self.Session()
        try:
            self._begin_write(session, f"image_runtime:{management_id}")
            row = session.get(ImageAccountRuntimeModel, management_id)
            if row is None:
                session.add(ImageAccountRuntimeModel(
                    management_id=management_id,
                    quota_remaining=None if quota_unknown or quota_unlimited else quota_remaining,
                    quota_unknown=bool(quota_unknown),
                    quota_unlimited=bool(quota_unlimited),
                    generated_count=0,
                    restore_at=restore_at,
                    updated_at=self._now(),
                ))
            session.commit()
        except Exception:
            session.rollback()
            raise
        finally:
            session.close()

    def replace_quota(
        self,
        management_id: str,
        *,
        quota_remaining: int | None,
        quota_unknown: bool,
        quota_unlimited: bool,
        restore_at: str | None,
        reset_generated: bool = True,
    ) -> None:
        management_id = str(management_id or "").strip()
        if not management_id:
            return
        session = self.Session()
        try:
            self._begin_write(session, f"image_runtime:{management_id}")
            row = session.get(ImageAccountRuntimeModel, management_id)
            remaining = None if quota_unknown or quota_unlimited else (
                None if quota_remaining is None else max(0, int(quota_remaining))
            )
            now = self._now()
            if row is None:
                session.add(ImageAccountRuntimeModel(
                    management_id=management_id,
                    quota_remaining=remaining,
                    quota_unknown=bool(quota_unknown),
                    quota_unlimited=bool(quota_unlimited),
                    generated_count=0,
                    restore_at=restore_at,
                    updated_at=now,
                ))
            else:
                row.quota_remaining = remaining
                row.quota_unknown = bool(quota_unknown)
                row.quota_unlimited = bool(quota_unlimited)
                row.restore_at = restore_at
                if reset_generated:
                    row.generated_count = 0
                row.updated_at = now
            session.commit()
        except Exception:
            session.rollback()
            raise
        finally:
            session.close()

    def try_acquire(
        self,
        management_id: str,
        instance_id: str,
        *,
        concurrency_limit: int,
        quota_remaining: int | None,
        quota_unknown: bool,
        quota_unlimited: bool,
        restore_at: str | None,
    ) -> str | None:
        management_id = str(management_id or "").strip()
        if not management_id:
            return None
        limit = max(1, int(concurrency_limit or 1))
        now_epoch = time.time()
        session = self.Session()
        try:
            self._begin_write(session, f"image_runtime:{management_id}")
            self._reap_locked(session, now_epoch)
            row = session.get(ImageAccountRuntimeModel, management_id)
            if row is None:
                row = ImageAccountRuntimeModel(
                    management_id=management_id,
                    quota_remaining=None if quota_unknown or quota_unlimited else quota_remaining,
                    quota_unknown=bool(quota_unknown),
                    quota_unlimited=bool(quota_unlimited),
                    generated_count=0,
                    restore_at=restore_at,
                    updated_at=self._now(),
                )
                session.add(row)
                session.flush()
            inflight = int(
                session.execute(
                    select(func.count()).select_from(ImageAccountSlotLeaseModel).where(
                        ImageAccountSlotLeaseModel.management_id == management_id
                    )
                ).scalar_one()
                or 0
            )
            if inflight >= limit:
                session.rollback()
                return None
            if (
                not bool(row.quota_unknown)
                and not bool(row.quota_unlimited)
                and row.quota_remaining is not None
                and int(row.quota_remaining) <= inflight
            ):
                session.rollback()
                return None
            lease_id = uuid.uuid4().hex
            session.add(ImageAccountSlotLeaseModel(
                lease_id=lease_id,
                management_id=management_id,
                instance_id=instance_id,
                expires_at=now_epoch + LEASE_TTL_SECONDS,
                created_at=self._now(),
            ))
            session.commit()
            return lease_id
        except Exception:
            session.rollback()
            raise
        finally:
            session.close()

    def release_lease(self, lease_id: str) -> None:
        lease_id = str(lease_id or "").strip()
        if not lease_id:
            return
        session = self.Session()
        try:
            self._begin_write(session, "image_runtime:cluster")
            session.execute(
                delete(ImageAccountSlotLeaseModel).where(
                    ImageAccountSlotLeaseModel.lease_id == lease_id
                )
            )
            session.commit()
        except Exception:
            session.rollback()
            raise
        finally:
            session.close()

    def consume_quota(self, management_id: str) -> ImageAccountRuntimeState | None:
        management_id = str(management_id or "").strip()
        if not management_id:
            return None
        session = self.Session()
        try:
            self._begin_write(session, f"image_runtime:{management_id}")
            row = session.get(ImageAccountRuntimeModel, management_id)
            if row is None:
                session.rollback()
                return None
            row.generated_count = max(0, int(row.generated_count or 0)) + 1
            if (
                not bool(row.quota_unknown)
                and not bool(row.quota_unlimited)
                and row.quota_remaining is not None
            ):
                row.quota_remaining = max(0, int(row.quota_remaining) - 1)
            row.updated_at = self._now()
            session.commit()
            return self.get_state(management_id)
        except Exception:
            session.rollback()
            raise
        finally:
            session.close()

    def mark_quota_exhausted(self, management_id: str) -> None:
        self.replace_quota(
            management_id,
            quota_remaining=0,
            quota_unknown=False,
            quota_unlimited=False,
            restore_at=None,
            reset_generated=False,
        )

    def inflight_counts(self) -> dict[str, int]:
        session = self.Session()
        try:
            self._reap_locked(session, time.time())
            session.commit()
            rows = session.execute(
                select(
                    ImageAccountSlotLeaseModel.management_id,
                    func.count(),
                ).group_by(ImageAccountSlotLeaseModel.management_id)
            ).all()
            return {str(management_id): int(count) for management_id, count in rows}
        except Exception:
            session.rollback()
            raise
        finally:
            session.close()

    def states(self) -> dict[str, ImageAccountRuntimeState]:
        inflight = self.inflight_counts()
        session = self.Session()
        try:
            rows = session.query(ImageAccountRuntimeModel).all()
            result: dict[str, ImageAccountRuntimeState] = {}
            for row in rows:
                management_id = str(row.management_id)
                result[management_id] = ImageAccountRuntimeState(
                    management_id=management_id,
                    quota_remaining=(
                        None if row.quota_remaining is None else int(row.quota_remaining)
                    ),
                    quota_unknown=bool(row.quota_unknown),
                    quota_unlimited=bool(row.quota_unlimited),
                    generated_count=max(0, int(row.generated_count or 0)),
                    restore_at=str(row.restore_at) if row.restore_at else None,
                    inflight=int(inflight.get(management_id, 0)),
                )
            for management_id, count in inflight.items():
                if management_id not in result:
                    result[management_id] = ImageAccountRuntimeState(
                        management_id=management_id,
                        quota_remaining=None,
                        quota_unknown=True,
                        quota_unlimited=False,
                        generated_count=0,
                        restore_at=None,
                        inflight=int(count),
                    )
            return result
        finally:
            session.close()

    def get_state(self, management_id: str) -> ImageAccountRuntimeState | None:
        return self.states().get(str(management_id or "").strip())

    def delete_accounts(self, management_ids: list[str]) -> None:
        ids = [str(item or "").strip() for item in management_ids if str(item or "").strip()]
        if not ids:
            return
        session = self.Session()
        try:
            self._begin_write(session, "image_runtime:cluster")
            session.execute(
                delete(ImageAccountSlotLeaseModel).where(
                    ImageAccountSlotLeaseModel.management_id.in_(ids)
                )
            )
            session.execute(
                delete(ImageAccountRuntimeModel).where(
                    ImageAccountRuntimeModel.management_id.in_(ids)
                )
            )
            session.commit()
        except Exception:
            session.rollback()
            raise
        finally:
            session.close()


class AccountLifecycleLeaseRepository:
    def __init__(self, database_url: str | None = None) -> None:
        self.database_url = database_url or resolve_database_url()
        self.engine = initialize_application_database(self.database_url)

    def scheduler_leader_lock(self, *, timeout_seconds: float = 0):
        from services.storage.coordination_repository import _DatabaseLease

        return _DatabaseLease(
            self,
            "account_lifecycle:scheduler_leader",
            lease_seconds=5,
            timeout_seconds=timeout_seconds,
        )
