"""Pinned-version batch scoring: every vessel query in a group is ranked against one berth version."""

from __future__ import annotations

from typing import Any, Iterable

from ..berth_query_planner import evaluate_single_query_metrics, rank_query_with_snapshots
from ..berth_query_planner.contracts import BerthSearchQuery
from ..core.harbor_wal import ReasonCode
from ..draft_inverted_seg.contracts import SegmentSnapshot
from ..shorepower_tombstone.contracts import TombstoneSnapshot
from .contracts import BatchScoreBundle


def score_ship_group(
    *,
    batch_id: str,
    ship_group_id: str,
    queries: Iterable[dict[str, Any]],
    generation_id: int,
    config_hash: str,
    segment_digest: str,
    tombstone_digest: str,
    version_digest: str,
    seg_snap: SegmentSnapshot | None,
    tomb_snap: TombstoneSnapshot | None,
    policy: dict[str, Any],
    k: int = 5,
) -> BatchScoreBundle:
    """Run the full ranking+metrics pipeline for one ship group on one pinned version."""
    rows: list[dict[str, Any]] = []
    for raw_item in queries:
        item = dict(raw_item)
        query = BerthSearchQuery.from_dict(item)
        response = rank_query_with_snapshots(
            query,
            gen_id=generation_id,
            config_hash=config_hash,
            seg_snap=seg_snap,
            tomb_snap=tomb_snap,
            cache_status=ReasonCode.VERSION_PINNED,
            policy=policy,
        )
        ranked_ids = [hit.berth_id for hit in response.hits]
        metrics = evaluate_single_query_metrics(
            query_id=query.query_id,
            ranked_berth_ids=ranked_ids,
            relevant_berths=item.get("relevant_berths", {}),
            k=k,
            total_candidates_before_tombstone=response.total_candidates_checked,
        )
        rows.append(
            {
                **metrics.to_dict(),
                "vessel_name": query.vessel_name,
                "ranked_berth_ids": ranked_ids,
                "tombstoned_berths": list(response.tombstoned_berths),
                "score_status_code": response.status_code,
                "hits": [hit.to_dict() for hit in response.hits],
            }
        )
    return BatchScoreBundle.create(
        batch_id=batch_id,
        ship_group_id=ship_group_id,
        generation_id=generation_id,
        config_hash=config_hash,
        segment_digest=segment_digest,
        tombstone_digest=tombstone_digest,
        version_digest=version_digest,
        k=k,
        rows=rows,
    )
