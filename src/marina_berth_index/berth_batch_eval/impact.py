"""Fast closure-impact diff: which vessels' recommendations move when new closures are compiled."""

from __future__ import annotations

import dataclasses
import time
import uuid
from typing import Any, Iterable

from ..berth_query_planner import rank_query_with_snapshots
from ..berth_query_planner.contracts import BerthSearchQuery
from ..core.harbor_wal import ReasonCode, compute_digest
from ..draft_inverted_seg.contracts import SegmentSnapshot
from ..shorepower_tombstone import evaluate_berth_window
from ..shorepower_tombstone.contracts import TombstoneSnapshot
from .contracts import ClosureImpactItem, ClosureImpactReport


def _rank_ids(
    raw_query: dict[str, Any],
    *,
    generation_id: int,
    config_hash: str,
    seg_snap: SegmentSnapshot,
    tomb_snap: TombstoneSnapshot | None,
    policy: dict[str, Any],
    k: int,
) -> tuple[list[str], Any]:
    query = BerthSearchQuery.from_dict(raw_query)
    # Diff the recommendation lists at the same cutoff K used for batch scoring.
    query = dataclasses.replace(query, top_k=max(1, int(k)))
    response = rank_query_with_snapshots(
        query,
        gen_id=generation_id,
        config_hash=config_hash,
        seg_snap=seg_snap,
        tomb_snap=tomb_snap,
        cache_status=ReasonCode.VERSION_PINNED,
        policy=policy,
    )
    return [hit.berth_id for hit in response.hits], response


def compute_closure_impact(
    queries: Iterable[dict[str, Any]],
    *,
    baseline_generation_id: int | None,
    candidate_generation_id: int | None = None,
    baseline_closure_version: int | None = None,
    candidate_closure_version: int | None = None,
    baseline_seg: SegmentSnapshot | None,
    baseline_tomb: TombstoneSnapshot | None,
    candidate_tomb: TombstoneSnapshot | None,
    policy: dict[str, Any],
    config_hash: str = "",
    k: int = 5,
    new_notice_ids: Iterable[str] = (),
    impact_id: str | None = None,
) -> ClosureImpactReport:
    """Compare rankings on the same segment with baseline vs candidate closure snapshots.

    The segment (berth physical version) is held constant on purpose: this isolates the
    effect of the new dredge closures so the duty officer can see affected ships immediately,
    while signed batch scores remain pinned to one full berth version elsewhere.
    """
    query_list = [dict(q) for q in queries]
    new_ids = tuple(str(nid) for nid in new_notice_ids)
    items: list[ClosureImpactItem] = []
    newly_closed_union: set[str] = set()
    new_id_set = set(new_ids)

    baseline_digest = baseline_tomb.tombstone_digest if baseline_tomb is not None else "NONE"
    candidate_digest = candidate_tomb.tombstone_digest if candidate_tomb is not None else "NONE"

    for raw in query_list:
        query = BerthSearchQuery.from_dict(raw)
        before_ids, before_resp = _rank_ids(
            raw,
            generation_id=baseline_generation_id or 0,
            config_hash=config_hash,
            seg_snap=baseline_seg,  # type: ignore[arg-type]
            tomb_snap=baseline_tomb,
            policy=policy,
            k=k,
        )
        after_ids, _after_resp = _rank_ids(
            raw,
            generation_id=candidate_generation_id or baseline_generation_id or 0,
            config_hash=config_hash,
            seg_snap=baseline_seg,  # type: ignore[arg-type]
            tomb_snap=candidate_tomb,
            policy=policy,
            k=k,
        )
        before_set = list(before_ids)
        after_set = set(after_ids)
        removed = tuple(bid for bid in before_set if bid not in after_set)
        added = tuple(bid for bid in after_ids if bid not in before_set)

        newly_closed: list[str] = []
        matched_new: list[str] = []
        for bid in before_set:
            base_ev = evaluate_berth_window(
                baseline_tomb, bid, query.window_start, query.window_end
            )
            cand_ev = evaluate_berth_window(
                candidate_tomb, bid, query.window_start, query.window_end
            )
            if cand_ev.is_tombstoned and not base_ev.is_tombstoned:
                newly_closed.append(bid)
                newly_closed_union.add(bid)
            for nid in cand_ev.matched_notice_ids:
                if nid in new_id_set and nid not in matched_new:
                    matched_new.append(nid)

        before_pos = {bid: idx + 1 for idx, bid in enumerate(before_set)}
        after_pos = {bid: idx + 1 for idx, bid in enumerate(after_ids)}
        rank_positions = {
            bid: {"before": before_pos.get(bid), "after": after_pos.get(bid)}
            for bid in sorted(set(before_set) | set(after_ids))
        }
        rank_changed = before_set != list(after_ids)
        affected = rank_changed or bool(newly_closed)
        items.append(
            ClosureImpactItem(
                query_id=query.query_id,
                vessel_name=query.vessel_name,
                affected=affected,
                baseline_ranked_ids=tuple(before_set),
                candidate_ranked_ids=tuple(after_ids),
                removed_recommended_berths=removed,
                added_recommended_berths=added,
                newly_tombstoned_berths=tuple(newly_closed),
                matched_new_notice_ids=tuple(matched_new),
                rank_changed=rank_changed,
                rank_positions=rank_positions,
            )
        )

    affected_count = sum(1 for item in items if item.affected)
    report_id = impact_id or f"IMPACT-{compute_digest({'ts': time.time(), 'n': len(query_list)})[:8]}-{uuid.uuid4().hex[:6]}"
    reason = (
        ReasonCode.CLOSURE_IMPACT_DETECTED
        if affected_count > 0
        else ReasonCode.CLOSURE_IMPACT_CLEAR
    )
    return ClosureImpactReport(
        impact_id=report_id,
        baseline_generation_id=baseline_generation_id,
        candidate_generation_id=candidate_generation_id,
        baseline_closure_version=baseline_closure_version,
        candidate_closure_version=candidate_closure_version,
        baseline_tombstone_digest=baseline_digest,
        candidate_tombstone_digest=candidate_digest,
        new_notice_ids=new_ids,
        newly_tombstoned_berth_ids=tuple(sorted(newly_closed_union)),
        affected_vessel_count=affected_count,
        total_vessel_count=len(items),
        reason_code=reason,
        items=tuple(items),
        generated_at=time.time(),
    )
