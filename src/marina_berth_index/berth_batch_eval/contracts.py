"""M8 contracts: pinned-version berth batch tests, signed receipts, closure impact, tripartite reconciliation."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from typing import Any

from ..core.harbor_wal import compute_digest
from ..shorepower_tombstone.contracts import TombstoneSnapshot


class BatchStatus:
    """Lifecycle states of a berth batch test."""

    CREATED = "CREATED"
    RUNNING = "RUNNING"
    SCORED = "SCORED"
    SIGNED = "SIGNED"

    ALL = (CREATED, RUNNING, SCORED, SIGNED)
    SIGNED_TERMINAL = (SIGNED,)


PUBLISHED_GENERATION_STATUSES: tuple[str, ...] = ("ACTIVE", "SUPERSEDED", "ROLLED_BACK")

EFFECTIVE_VERSION_EVENT_KINDS: tuple[str, ...] = (
    "PUBLISH",
    "GENERATION_ROLLBACK",
    "EMERGENCY_DREDGE_RECALL",
)


def build_version_digest(
    generation_id: int,
    config_hash: str,
    segment_digest: str,
    tombstone_digest: str,
) -> str:
    """Fingerprint of one immutable berth version (index + closures + policy)."""
    return compute_digest(
        {
            "generation_id": int(generation_id),
            "config_hash": str(config_hash),
            "segment_digest": str(segment_digest),
            "tombstone_digest": str(tombstone_digest),
        }
    )


def build_score_digest(
    *,
    batch_id: str,
    ship_group_id: str,
    generation_id: int,
    version_digest: str,
    k: int,
    rows: list[dict[str, Any]] | tuple[dict[str, Any], ...],
) -> str:
    """Deterministic digest over the actual per-vessel score rows posted to the ledger."""
    canonical_rows = [_canonical_score_row(row) for row in rows]
    return compute_digest(
        {
            "batch_id": str(batch_id),
            "ship_group_id": str(ship_group_id),
            "generation_id": int(generation_id),
            "version_digest": str(version_digest),
            "k": int(k),
            "rows": canonical_rows,
        }
    )


def _canonical_score_row(row: dict[str, Any]) -> dict[str, Any]:
    """Normalize one per-vessel score row so receipt/ledger comparisons are order/shape stable."""
    return {
        "query_id": str(row.get("query_id", "")),
        "vessel_name": str(row.get("vessel_name", "")),
        "status_code": str(row.get("status_code", "")),
        "ndcg_at_k": float(row.get("ndcg_at_k", 0.0)),
        "mrr_at_k": float(row.get("mrr_at_k", 0.0)),
        "recall_at_k": float(row.get("recall_at_k", 0.0)),
        "relevant_count": int(row.get("relevant_count", 0)),
        "retrieved_count": int(row.get("retrieved_count", 0)),
        "ranked_berth_ids": [str(b) for b in row.get("ranked_berth_ids", [])],
        "tombstoned_berths": [str(b) for b in row.get("tombstoned_berths", [])],
    }


@dataclass(frozen=True)
class BatchScoreBundle:
    """Complete score bundle for one ship group tested against one pinned berth version."""

    batch_id: str
    ship_group_id: str
    generation_id: int
    config_hash: str
    segment_digest: str
    tombstone_digest: str
    version_digest: str
    k: int
    query_count: int
    valid_query_count: int
    empty_relevant_count: int
    tombstoned_empty_count: int
    macro_ndcg: float
    macro_mrr: float
    macro_recall: float
    rows: tuple[dict[str, Any], ...]
    score_digest: str

    @classmethod
    def create(
        cls,
        *,
        batch_id: str,
        ship_group_id: str,
        generation_id: int,
        config_hash: str,
        segment_digest: str,
        tombstone_digest: str,
        version_digest: str,
        k: int,
        rows: list[dict[str, Any]] | tuple[dict[str, Any], ...],
    ) -> "BatchScoreBundle":
        row_tuple = tuple(dict(r) for r in rows)
        valid_rows = [
            r for r in row_tuple if str(r.get("status_code")) != "EMPTY_RELEVANT_SET"
        ]
        denom = len(valid_rows)
        macro_ndcg = sum(float(r.get("ndcg_at_k", 0.0)) for r in valid_rows) / denom if denom else 0.0
        macro_mrr = sum(float(r.get("mrr_at_k", 0.0)) for r in valid_rows) / denom if denom else 0.0
        macro_recall = (
            sum(float(r.get("recall_at_k", 0.0)) for r in valid_rows) / denom if denom else 0.0
        )
        score_digest = build_score_digest(
            batch_id=batch_id,
            ship_group_id=ship_group_id,
            generation_id=generation_id,
            version_digest=version_digest,
            k=k,
            rows=row_tuple,
        )
        return cls(
            batch_id=batch_id,
            ship_group_id=ship_group_id,
            generation_id=generation_id,
            config_hash=config_hash,
            segment_digest=segment_digest,
            tombstone_digest=tombstone_digest,
            version_digest=version_digest,
            k=k,
            query_count=len(row_tuple),
            valid_query_count=denom,
            empty_relevant_count=sum(
                1 for r in row_tuple if str(r.get("status_code")) == "EMPTY_RELEVANT_SET"
            ),
            tombstoned_empty_count=sum(
                1 for r in row_tuple if str(r.get("status_code")) == "ALL_BERTHS_TOMBSTONED"
            ),
            macro_ndcg=macro_ndcg,
            macro_mrr=macro_mrr,
            macro_recall=macro_recall,
            rows=row_tuple,
            score_digest=score_digest,
        )

    def to_dict(self) -> dict[str, Any]:
        per_query = [
            {
                "query_id": str(r.get("query_id", "")),
                "status_code": str(r.get("status_code", "")),
                "ndcg_at_k": float(r.get("ndcg_at_k", 0.0)),
                "mrr_at_k": float(r.get("mrr_at_k", 0.0)),
                "recall_at_k": float(r.get("recall_at_k", 0.0)),
                "relevant_count": int(r.get("relevant_count", 0)),
                "retrieved_count": int(r.get("retrieved_count", 0)),
            }
            for r in self.rows
        ]
        return {
            "batch_id": self.batch_id,
            "ship_group_id": self.ship_group_id,
            "generation_id": self.generation_id,
            "config_hash": self.config_hash,
            "segment_digest": self.segment_digest,
            "tombstone_digest": self.tombstone_digest,
            "version_digest": self.version_digest,
            "k": self.k,
            "total_queries": self.query_count,
            "query_count": self.query_count,
            "valid_queries": self.valid_query_count,
            "valid_query_count": self.valid_query_count,
            "empty_relevant_count": self.empty_relevant_count,
            "tombstoned_empty_count": self.tombstoned_empty_count,
            "macro_ndcg": round(self.macro_ndcg, 6),
            "macro_mrr": round(self.macro_mrr, 6),
            "macro_recall": round(self.macro_recall, 6),
            "per_query": per_query,
            "rows": [dict(r) for r in self.rows],
            "score_digest": self.score_digest,
        }


@dataclass(frozen=True)
class BatchTestRecord:
    """Persisted batch test aggregate row (lifecycle + pinned version + score bundle reference)."""

    batch_id: str
    ship_group_id: str
    generation_id: int
    config_hash: str
    segment_digest: str
    tombstone_digest: str
    version_digest: str
    k: int
    status: str
    queries: tuple[dict[str, Any], ...] = field(default_factory=tuple)
    score_digest: str | None = None
    bundle: BatchScoreBundle | None = None
    receipt_id: str | None = None
    ledger_receipt_id: str | None = None
    ledger_digest: str | None = None
    receipt_digest: str | None = None
    operator_id: str = "batch_test_duty"
    created_at: float = 0.0
    updated_at: float = 0.0
    signed_at: float | None = None

    @property
    def receipt_business_id(self) -> str:
        return f"BATCH-RCPT-{self.batch_id}"

    def to_dict(self, include_queries: bool = True) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "batch_id": self.batch_id,
            "ship_group_id": self.ship_group_id,
            "generation_id": self.generation_id,
            "config_hash": self.config_hash,
            "segment_digest": self.segment_digest,
            "tombstone_digest": self.tombstone_digest,
            "version_digest": self.version_digest,
            "version": {
                "generation_id": self.generation_id,
                "config_hash": self.config_hash,
                "segment_digest": self.segment_digest,
                "tombstone_digest": self.tombstone_digest,
                "version_digest": self.version_digest,
            },
            "k": self.k,
            "status": self.status,
            "score_digest": self.score_digest,
            "receipt_id": self.receipt_id,
            "ledger_receipt_id": self.ledger_receipt_id,
            "ledger_digest": self.ledger_digest,
            "receipt_digest": self.receipt_digest,
            "operator_id": self.operator_id,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
            "signed_at": self.signed_at,
            "report": self.bundle.to_dict() if self.bundle is not None else None,
        }
        if include_queries:
            payload["queries"] = [dict(q) for q in self.queries]
        return payload


@dataclass(frozen=True)
class SigningDecision:
    """System-controlled signing gate decision for one batch."""

    batch_id: str
    allowed: bool
    reason_code: str
    checks: dict[str, bool] = field(default_factory=dict)
    blockers: tuple[str, ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        return {
            "batch_id": self.batch_id,
            "signable": self.allowed,
            "allowed": self.allowed,
            "reason_code": self.reason_code,
            "checks": dict(self.checks),
            "blockers": list(self.blockers),
        }


@dataclass(frozen=True)
class BatchTestReceipt:
    """Reconciliation-capable signed receipt for a batch test score bundle."""

    receipt_id: str
    batch_id: str
    ship_group_id: str
    generation_id: int
    config_hash: str
    segment_digest: str
    tombstone_digest: str
    version_digest: str
    k: int
    query_count: int
    valid_query_count: int
    empty_relevant_count: int
    macro_ndcg: float
    macro_mrr: float
    macro_recall: float
    score_digest: str
    ledger_receipt_id: str
    ledger_digest: str
    receipt_digest: str
    issued_at: float
    operator_id: str = "batch_test_duty"
    status: str = BatchStatus.SIGNED
    reason_code: str = "OK"

    @property
    def id(self) -> str:
        return self.receipt_id

    @property
    def batch_receipt_id(self) -> str:
        return self.receipt_id

    def version_pin(self) -> dict[str, Any]:
        return {
            "generation_id": self.generation_id,
            "config_hash": self.config_hash,
            "segment_digest": self.segment_digest,
            "tombstone_digest": self.tombstone_digest,
            "version_digest": self.version_digest,
        }

    def business_body(self) -> dict[str, Any]:
        """Canonical receipt content covered by receipt_digest (ledger chain refs excluded)."""
        return {
            "receipt_id": self.receipt_id,
            "batch_id": self.batch_id,
            "ship_group_id": self.ship_group_id,
            "status": self.status,
            "reason_code": self.reason_code,
            "operator_id": self.operator_id,
            "issued_at": self.issued_at,
            "k": self.k,
            "query_count": self.query_count,
            "valid_query_count": self.valid_query_count,
            "empty_relevant_count": self.empty_relevant_count,
            "macro_ndcg": round(self.macro_ndcg, 6),
            "macro_mrr": round(self.macro_mrr, 6),
            "macro_recall": round(self.macro_recall, 6),
            "score_digest": self.score_digest,
            "version_pin": self.version_pin(),
        }

    def to_dict(self) -> dict[str, Any]:
        payload = asdict(self)
        payload["version"] = self.version_pin()
        payload["version_pin"] = self.version_pin()
        payload["id"] = self.receipt_id
        payload["scores_digest"] = self.score_digest
        payload["score"] = {
            "macro_ndcg": round(self.macro_ndcg, 6),
            "macro_mrr": round(self.macro_mrr, 6),
            "macro_recall": round(self.macro_recall, 6),
            "query_count": self.query_count,
            "valid_query_count": self.valid_query_count,
            "score_digest": self.score_digest,
        }
        return payload


@dataclass(frozen=True)
class ReceiptVerification:
    """Result of cross-checking a receipt against the batch store and chained ledger."""

    receipt_id: str
    batch_id: str
    verified: bool
    reason_code: str
    checks: dict[str, bool] = field(default_factory=dict)
    discrepancies: tuple[str, ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        return {
            "receipt_id": self.receipt_id,
            "batch_id": self.batch_id,
            "verified": self.verified,
            "ok": self.verified,
            "reason_code": self.reason_code,
            "checks": dict(self.checks),
            "discrepancies": list(self.discrepancies),
        }


@dataclass(frozen=True)
class ClosureImpactItem:
    """Per-vessel recommendation diff caused by newly compiled dredge closures."""

    query_id: str
    vessel_name: str
    affected: bool
    baseline_ranked_ids: tuple[str, ...]
    candidate_ranked_ids: tuple[str, ...]
    removed_recommended_berths: tuple[str, ...]
    added_recommended_berths: tuple[str, ...]
    newly_tombstoned_berths: tuple[str, ...]
    matched_new_notice_ids: tuple[str, ...]
    rank_changed: bool
    rank_positions: dict[str, dict[str, int | None]] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "query_id": self.query_id,
            "vessel_query_id": self.query_id,
            "vessel_name": self.vessel_name,
            "affected": self.affected,
            "changed": self.affected,
            "rank_changed": self.rank_changed,
            "baseline_ranked_ids": list(self.baseline_ranked_ids),
            "candidate_ranked_ids": list(self.candidate_ranked_ids),
            "before_ranked_ids": list(self.baseline_ranked_ids),
            "after_ranked_ids": list(self.candidate_ranked_ids),
            "removed_recommended_berths": list(self.removed_recommended_berths),
            "added_recommended_berths": list(self.added_recommended_berths),
            "newly_tombstoned_berths": list(self.newly_tombstoned_berths),
            "matched_new_notice_ids": list(self.matched_new_notice_ids),
            "rank_positions": {
                bid: {"before": pos.get("before"), "after": pos.get("after")}
                for bid, pos in sorted(self.rank_positions.items())
            },
        }


@dataclass(frozen=True)
class ClosureImpactReport:
    """Fast concurrent impact view: which vessels' recommendations move under new closures."""

    impact_id: str
    baseline_generation_id: int | None
    candidate_generation_id: int | None
    baseline_closure_version: int | None
    candidate_closure_version: int | None
    baseline_tombstone_digest: str
    candidate_tombstone_digest: str
    new_notice_ids: tuple[str, ...]
    newly_tombstoned_berth_ids: tuple[str, ...]
    affected_vessel_count: int
    total_vessel_count: int
    reason_code: str
    items: tuple[ClosureImpactItem, ...]
    generated_at: float

    @property
    def affected_vessel_ids(self) -> tuple[str, ...]:
        return tuple(item.query_id for item in self.items if item.affected)

    def to_dict(self) -> dict[str, Any]:
        return {
            "impact_id": self.impact_id,
            "baseline_generation_id": self.baseline_generation_id,
            "candidate_generation_id": self.candidate_generation_id,
            "baseline_closure_version": self.baseline_closure_version,
            "candidate_closure_version": self.candidate_closure_version,
            "baseline_tombstone_digest": self.baseline_tombstone_digest,
            "candidate_tombstone_digest": self.candidate_tombstone_digest,
            "new_notice_ids": list(self.new_notice_ids),
            "new_closure_notice_ids": list(self.new_notice_ids),
            "newly_tombstoned_berth_ids": list(self.newly_tombstoned_berth_ids),
            "affected_vessel_count": self.affected_vessel_count,
            "total_vessel_count": self.total_vessel_count,
            "affected_vessel_ids": list(self.affected_vessel_ids),
            "impacted_vessel_ids": list(self.affected_vessel_ids),
            "affected_queries": list(self.affected_vessel_ids),
            "reason_code": self.reason_code,
            "generated_at": self.generated_at,
            "items": [item.to_dict() for item in self.items],
        }


@dataclass(frozen=True)
class ClosureVersionRecord:
    """Append-only compiled closure version; published versions are never rewritten."""

    closure_version: int
    compile_id: str
    base_closure_version: int | None
    bound_generation_id: int | None
    tombstone_digest: str
    notice_count: int
    overlap_conflict_count: int
    snapshot: TombstoneSnapshot
    created_at: float
    immutable: bool = True
    rewritten_in_place: bool = False
    target_generation_status: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "closure_version": self.closure_version,
            "compile_id": self.compile_id,
            "base_closure_version": self.base_closure_version,
            "base_closure_version_id": self.base_closure_version,
            "bound_generation_id": self.bound_generation_id,
            "generation_id": self.bound_generation_id,
            "tombstone_digest": self.tombstone_digest,
            "notice_count": self.notice_count,
            "overlap_conflict_count": self.overlap_conflict_count,
            "created_at": self.created_at,
            "immutable": self.immutable,
            "rewritten_in_place": self.rewritten_in_place,
            "target_generation_status": self.target_generation_status,
            "snapshot": self.snapshot.to_dict(),
            "notices_by_berth": self.snapshot.to_dict()["notices_by_berth"],
            "overlap_conflicts": [c.to_dict() for c in self.snapshot.overlap_conflicts],
        }


@dataclass(frozen=True)
class VersionTripartiteReport:
    """Three-way consistency: published view file, in-use pointer, latest effective ledger record."""

    verified: bool
    reason_code: str
    view_generation_id: int | None
    pointer_generation_id: int | None
    ledger_generation_id: int | None
    view_lock_version: int | None
    pointer_lock_version: int | None
    view_config_hash: str | None
    pointer_config_hash: str | None
    ledger_receipt_id: str | None
    ledger_event_kind: str | None
    ledger_digest: str | None
    checks: dict[str, bool] = field(default_factory=dict)
    discrepancies: tuple[str, ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        return {
            "verified": self.verified,
            "ok": self.verified,
            "reason_code": self.reason_code,
            "published_view": {
                "generation_id": self.view_generation_id,
                "active_generation_id": self.view_generation_id,
                "lock_version": self.view_lock_version,
                "config_hash": self.view_config_hash,
            },
            "in_use_version": {
                "generation_id": self.pointer_generation_id,
                "active_generation_id": self.pointer_generation_id,
                "lock_version": self.pointer_lock_version,
                "config_hash": self.pointer_config_hash,
            },
            "ledger_latest_effective": {
                "generation_id": self.ledger_generation_id,
                "receipt_id": self.ledger_receipt_id,
                "event_kind": self.ledger_event_kind,
                "digest": self.ledger_digest,
            },
            "view_generation_id": self.view_generation_id,
            "pointer_generation_id": self.pointer_generation_id,
            "ledger_generation_id": self.ledger_generation_id,
            "view_lock_version": self.view_lock_version,
            "pointer_lock_version": self.pointer_lock_version,
            "ledger_receipt_id": self.ledger_receipt_id,
            "ledger_event_kind": self.ledger_event_kind,
            "checks": dict(self.checks),
            "discrepancies": list(self.discrepancies),
        }
