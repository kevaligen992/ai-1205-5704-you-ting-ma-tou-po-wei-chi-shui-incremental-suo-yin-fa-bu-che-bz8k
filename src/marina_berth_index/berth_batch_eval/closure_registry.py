"""Append-only closure compilation registry with published-version immutability guarantees."""

from __future__ import annotations

import json
import time
from typing import Any, Iterable

from ..core.harbor_wal import HarborWalStore, MarinaIndexError, ReasonCode
from ..shorepower_tombstone import compile_tombstone_snapshot
from ..shorepower_tombstone.contracts import DredgeClosureNotice, TombstoneSnapshot
from .batch_store import BatchTestStore
from .contracts import PUBLISHED_GENERATION_STATUSES, ClosureVersionRecord


def load_generation_tombstone_snapshot(
    store: HarborWalStore,
    generation_id: int,
) -> TombstoneSnapshot | None:
    """Load the tombstone snapshot pinned to a harbor generation from SQLite WAL."""
    with store.connect() as conn:
        row = conn.execute(
            "SELECT snapshot_json FROM harbor_tombstone_snapshots WHERE generation_id = ?;",
            (int(generation_id),),
        ).fetchone()
    if row is None:
        return None
    return TombstoneSnapshot.from_dict(json.loads(str(row["snapshot_json"])))


def generation_status(store: HarborWalStore, generation_id: int) -> str | None:
    with store.connect() as conn:
        row = conn.execute(
            "SELECT status FROM harbor_generations WHERE generation_id = ?;",
            (int(generation_id),),
        ).fetchone()
    return str(row["status"]) if row is not None else None


def assert_published_closure_immutable(store: HarborWalStore, generation_id: int) -> None:
    """Raise PUBLISHED_CLOSURE_IMMUTABLE when a published generation owns closure records."""
    status = generation_status(store, generation_id)
    if status is not None and status in PUBLISHED_GENERATION_STATUSES:
        existing = load_generation_tombstone_snapshot(store, generation_id)
        if existing is not None:
            raise MarinaIndexError(
                ReasonCode.PUBLISHED_CLOSURE_IMMUTABLE,
                f"Generation {generation_id} is {status} and its compiled closure records are "
                "published; they must not be rewritten in place. Compile a new closure version.",
            )


class ClosureVersionRegistry:
    """Compile closure notices into monotonic, content-digested, append-only versions."""

    def __init__(self, store: HarborWalStore, repo: BatchTestStore | None = None) -> None:
        self._store = store
        self._repo = repo or BatchTestStore(store)

    @property
    def repo(self) -> BatchTestStore:
        return self._repo

    def _resolve_base_snapshot(
        self,
        *,
        base_closure_version: int | None,
        base_generation_id: int | None,
    ) -> TombstoneSnapshot | None:
        if base_closure_version is not None:
            row = self._repo.get_closure_version_row(int(base_closure_version))
            if row is None:
                raise MarinaIndexError(
                    ReasonCode.CLOSURE_VERSION_IMMUTABLE,
                    f"Base closure version {base_closure_version} does not exist",
                )
            return TombstoneSnapshot.from_dict(json.loads(str(row["snapshot_json"])))
        if base_generation_id is not None:
            return load_generation_tombstone_snapshot(self._store, int(base_generation_id))
        return None

    def compile(
        self,
        raw_notices: Iterable[dict[str, Any] | DredgeClosureNotice],
        *,
        base_closure_version: int | None = None,
        base_generation_id: int | None = None,
        bound_generation_id: int | None = None,
        on_published_target: str = "new_version",
        compile_id: str | None = None,
        now: float | None = None,
    ) -> ClosureVersionRecord:
        """Compile a new immutable closure version.

        The registry never UPDATEs existing closure versions and never rewrites the
        ``harbor_tombstone_snapshots`` row of a published harbor generation. When
        ``bound_generation_id`` points at a published generation, the default
        ``on_published_target="new_version"`` path simply appends a fresh closure version
        (the published records stay byte-for-byte untouched); ``"reject"`` raises
        ``PUBLISHED_CLOSURE_IMMUTABLE``.
        """
        target_status: str | None = None
        if bound_generation_id is not None:
            target_status = generation_status(self._store, int(bound_generation_id))
            if (
                on_published_target == "reject"
                and target_status in PUBLISHED_GENERATION_STATUSES
                and load_generation_tombstone_snapshot(self._store, int(bound_generation_id))
                is not None
            ):
                assert_published_closure_immutable(self._store, int(bound_generation_id))

        base_snap = self._resolve_base_snapshot(
            base_closure_version=base_closure_version,
            base_generation_id=base_generation_id,
        )

        created_at = now if now is not None else time.time()
        closure_version = self._repo.next_closure_version()
        parsed_notices: list[DredgeClosureNotice] = []
        for idx, item in enumerate(raw_notices):
            if isinstance(item, DredgeClosureNotice):
                parsed_notices.append(item)
                continue
            try:
                parsed_notices.append(DredgeClosureNotice.from_dict(item))
            except (KeyError, TypeError, ValueError) as exc:
                raise MarinaIndexError(
                    "MALFORMED_CLOSURE_NOTICE",
                    f"Closure notice at index {idx} is malformed: {type(exc).__name__}: {exc}",
                ) from exc
        snapshot = compile_tombstone_snapshot(
            generation_id=closure_version,
            notices=parsed_notices,
            base_snapshot=base_snap,
        )
        cid = compile_id or f"CLV-{closure_version:04d}-{snapshot.tombstone_digest[:8]}"
        self._repo.insert_closure_version(
            closure_version=closure_version,
            compile_id=cid,
            base_closure_version=base_closure_version,
            bound_generation_id=bound_generation_id,
            snapshot=snapshot,
            created_at=created_at,
        )
        return ClosureVersionRecord(
            closure_version=closure_version,
            compile_id=cid,
            base_closure_version=base_closure_version,
            bound_generation_id=bound_generation_id,
            tombstone_digest=snapshot.tombstone_digest,
            notice_count=sum(len(v) for v in snapshot.notices_by_berth.values()),
            overlap_conflict_count=len(snapshot.overlap_conflicts),
            snapshot=snapshot,
            created_at=created_at,
            immutable=True,
            rewritten_in_place=False,
            target_generation_status=target_status,
        )

    def get_version(self, closure_version: int) -> ClosureVersionRecord | None:
        row = self._repo.get_closure_version_row(int(closure_version))
        if row is None:
            return None
        parsed = self._repo.row_to_closure_record(row)
        return ClosureVersionRecord(
            closure_version=parsed["closure_version"],
            compile_id=parsed["compile_id"],
            base_closure_version=parsed["base_closure_version"],
            bound_generation_id=parsed["bound_generation_id"],
            tombstone_digest=parsed["tombstone_digest"],
            notice_count=parsed["notice_count"],
            overlap_conflict_count=parsed["overlap_conflict_count"],
            snapshot=parsed["snapshot"],
            created_at=parsed["created_at"],
        )

    def latest_version(self) -> ClosureVersionRecord | None:
        row = self._repo.get_latest_closure_version_row()
        if row is None:
            return None
        parsed = self._repo.row_to_closure_record(row)
        return ClosureVersionRecord(
            closure_version=parsed["closure_version"],
            compile_id=parsed["compile_id"],
            base_closure_version=parsed["base_closure_version"],
            bound_generation_id=parsed["bound_generation_id"],
            tombstone_digest=parsed["tombstone_digest"],
            notice_count=parsed["notice_count"],
            overlap_conflict_count=parsed["overlap_conflict_count"],
            snapshot=parsed["snapshot"],
            created_at=parsed["created_at"],
        )

    def list_versions(self) -> list[ClosureVersionRecord]:
        records: list[ClosureVersionRecord] = []
        for row in self._repo.list_closure_version_rows():
            parsed = self._repo.row_to_closure_record(row)
            records.append(
                ClosureVersionRecord(
                    closure_version=parsed["closure_version"],
                    compile_id=parsed["compile_id"],
                    base_closure_version=parsed["base_closure_version"],
                    bound_generation_id=parsed["bound_generation_id"],
                    tombstone_digest=parsed["tombstone_digest"],
                    notice_count=parsed["notice_count"],
                    overlap_conflict_count=parsed["overlap_conflict_count"],
                    snapshot=parsed["snapshot"],
                    created_at=parsed["created_at"],
                )
            )
        return records
