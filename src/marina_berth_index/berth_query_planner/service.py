"""Public facade service for M5 multi-signal berth search and offline evaluation."""

from __future__ import annotations

from typing import Any, Iterable

from ..core.harbor_wal import ReasonCode
from ..draft_inverted_seg.contracts import SegmentSnapshot
from ..draft_inverted_seg.service import DraftInvertedSegService
from ..harbor_atomic_switch.service import HarborAtomicSwitchService
from ..shorepower_tombstone.contracts import TombstoneSnapshot
from ..shorepower_tombstone.service import ShorepowerTombstoneService
from .bm25_berth_ranker import (
    compute_bm25_scores,
    compute_draft_fit_score,
    compute_shorepower_match_score,
    evaluate_single_query_metrics,
    fuse_multi_signal_scores,
    stabilized_logsumexp,
    stabilized_softmax,
    tokenize_query_text,
)
from .contracts import (
    BerthCandidateScore,
    BerthSearchQuery,
    BerthSearchResponse,
    EvalQueryResult,
    EvalSuiteReport,
)


class BerthQueryPlannerService:
    """Execute generation-aware berth search and offline retrieval evaluation."""

    def __init__(
        self,
        segment_service: DraftInvertedSegService,
        tombstone_service: ShorepowerTombstoneService,
        switch_service: HarborAtomicSwitchService,
        policy: dict[str, Any],
        config_hash: str,
    ) -> None:
        self._segment_service = segment_service
        self._tombstone_service = tombstone_service
        self._switch_service = switch_service
        self._policy = dict(policy)
        self._config_hash = config_hash
        self._cached_key: tuple[int, str, str, str] | None = None
        self._cached_segments: SegmentSnapshot | None = None
        self._cached_tombstones: TombstoneSnapshot | None = None

    def update_policy(self, policy: dict[str, Any], config_hash: str) -> None:
        """Update scoring policy and invalidate reader cache if config_hash changed."""
        if config_hash != self._config_hash:
            self._cached_key = None
            self._cached_segments = None
            self._cached_tombstones = None
        self._policy = dict(policy)
        self._config_hash = config_hash

    def _resolve_active_snapshots(
        self,
    ) -> tuple[int, str, SegmentSnapshot | None, TombstoneSnapshot | None, str]:
        ptr = self._switch_service.current_pointer()
        gen_id = ptr.active_generation_id
        if gen_id <= 0:
            return 0, self._config_hash, None, None, ReasonCode.CACHE_INVALIDATED_GEN_SWITCH

        if (
            self._cached_key is not None
            and self._cached_key[0] == gen_id
            and self._cached_key[1] == self._config_hash
            and self._cached_segments is not None
        ):
            return (
                gen_id,
                self._config_hash,
                self._cached_segments,
                self._cached_tombstones,
                ReasonCode.CACHE_HIT,
            )

        seg_snap = self._segment_service.load_generation_snapshot(gen_id)
        tomb_snap = self._tombstone_service.load_snapshot(gen_id)
        seg_digest = seg_snap.segment_digest if seg_snap else "none"
        tomb_digest = tomb_snap.tombstone_digest if tomb_snap else "none"
        self._cached_key = (gen_id, self._config_hash, seg_digest, tomb_digest)
        self._cached_segments = seg_snap
        self._cached_tombstones = tomb_snap
        return gen_id, self._config_hash, seg_snap, tomb_snap, ReasonCode.CACHE_INVALIDATED_GEN_SWITCH

    def search(self, query: BerthSearchQuery) -> BerthSearchResponse:
        """Run multi-way candidate retrieval, tombstone filtering, and RRF/Z-score ranking."""
        gen_id, cfg_hash, seg_snap, tomb_snap, cache_status = self._resolve_active_snapshots()
        return rank_query_with_snapshots(
            query,
            gen_id=gen_id,
            config_hash=cfg_hash,
            seg_snap=seg_snap,
            tomb_snap=tomb_snap,
            cache_status=cache_status,
            policy=self._policy,
        )

    def search_for_generation(
        self,
        query: BerthSearchQuery,
        generation_id: int,
    ) -> BerthSearchResponse:
        """Rank against an explicitly pinned generation snapshot.

        Batch evaluation uses this entry point so a concurrent publish/closure switch can
        never change the berth version the scores are computed from.
        """
        seg_snap = self._segment_service.load_generation_snapshot(generation_id)
        tomb_snap = self._tombstone_service.load_snapshot(generation_id)
        return rank_query_with_snapshots(
            query,
            gen_id=generation_id,
            config_hash=self._config_hash,
            seg_snap=seg_snap,
            tomb_snap=tomb_snap,
            cache_status=ReasonCode.VERSION_PINNED,
            policy=self._policy,
        )

    def evaluate_suite_for_generation(
        self,
        raw_queries: Iterable[dict[str, Any]],
        generation_id: int,
        k: int = 5,
    ) -> EvalSuiteReport:
        """Evaluate NDCG@K/MRR@K/Recall@K against one pinned generation only."""
        per_query: list[EvalQueryResult] = []
        for item in raw_queries:
            query = BerthSearchQuery.from_dict(item)
            response = self.search_for_generation(query, generation_id)
            ranked_ids = [hit.berth_id for hit in response.hits]
            relevant = item.get("relevant_berths", {})
            per_query.append(
                evaluate_single_query_metrics(
                    query_id=query.query_id,
                    ranked_berth_ids=ranked_ids,
                    relevant_berths=relevant,
                    k=k,
                    total_candidates_before_tombstone=response.total_candidates_checked,
                )
            )
        return _aggregate_suite_report(
            generation_id=generation_id,
            config_hash=self._config_hash,
            k=k,
            per_query=per_query,
        )

    def evaluate_suite(
        self,
        raw_queries: Iterable[dict[str, Any]],
        k: int = 5,
    ) -> EvalSuiteReport:
        """Evaluate NDCG@K, MRR@K, Recall@K across queries with empty-relevant safety."""
        per_query: list[EvalQueryResult] = []
        active_gen = 0
        for item in raw_queries:
            query = BerthSearchQuery.from_dict(item)
            response = self.search(query)
            active_gen = response.generation_id
            ranked_ids = [hit.berth_id for hit in response.hits]
            relevant = item.get("relevant_berths", {})
            per_query.append(
                evaluate_single_query_metrics(
                    query_id=query.query_id,
                    ranked_berth_ids=ranked_ids,
                    relevant_berths=relevant,
                    k=k,
                    total_candidates_before_tombstone=response.total_candidates_checked,
                )
            )

        report = _aggregate_suite_report(
            generation_id=active_gen,
            config_hash=self._config_hash,
            k=k,
            per_query=per_query,
        )
        return report

    def calibrate_logits(self, logits: list[float], temperature: float = 1.0) -> dict[str, Any]:
        """Expose numerically stabilized logsumexp & softmax calibration for diagnostics."""
        lse = stabilized_logsumexp(logits)
        probs = stabilized_softmax(logits, temperature=temperature)
        return {
            "logsumexp": lse,
            "probabilities": probs,
            "prob_sum": sum(probs),
        }


def rank_query_with_snapshots(
    query: BerthSearchQuery,
    *,
    gen_id: int,
    config_hash: str,
    seg_snap: SegmentSnapshot | None,
    tomb_snap: TombstoneSnapshot | None,
    cache_status: str,
    policy: dict[str, Any],
) -> BerthSearchResponse:
    """Rank one query against explicitly supplied generation snapshots.

    Shared by the live active-generation search and the pinned batch/impact paths so that
    batch scores and impact diffs always use the exact same scoring implementation.
    """
    if seg_snap is None or not seg_snap.docs:
        return BerthSearchResponse(
            query_id=query.query_id,
            generation_id=gen_id,
            config_hash=config_hash,
            cache_status=cache_status,
            status_code=ReasonCode.ALL_BERTHS_TOMBSTONED,
            hits=(),
        )

    keel_margin = float(policy.get("keel_clearance_margin_m", 0.35))
    beam_margin = float(policy.get("beam_clearance_margin_m", 0.25))
    loa_margin = float(policy.get("loa_clearance_margin_m", 0.5))

    physical_candidates = filter_physical_candidates(
        seg_snap,
        min_draft_m=query.vessel_draft_m + keel_margin,
        min_loa_m=query.vessel_loa_m + loa_margin,
        min_beam_m=query.vessel_beam_m + beam_margin,
        required_shorepower=query.required_shorepower,
    )

    open_candidates, tomb_evals = _filter_open(
        tomb_snap,
        berth_ids=physical_candidates,
        window_start=query.window_start,
        window_end=query.window_end,
        required_shorepower=query.required_shorepower,
    )
    closed_ids = tuple(bid for bid in physical_candidates if bid not in open_candidates)

    if not open_candidates:
        return BerthSearchResponse(
            query_id=query.query_id,
            generation_id=gen_id,
            config_hash=config_hash,
            cache_status=cache_status,
            status_code=ReasonCode.ALL_BERTHS_TOMBSTONED,
            hits=(),
            tombstoned_berths=closed_ids,
            total_candidates_checked=len(physical_candidates),
        )

    bm25_cfg = policy.get("bm25", {})
    fusion_cfg = policy.get("fusion", {})
    query_terms = tokenize_query_text(query.facility_query)

    draft_scores = {
        bid: compute_draft_fit_score(
            seg_snap.docs[bid],
            vessel_draft_m=query.vessel_draft_m,
            vessel_loa_m=query.vessel_loa_m,
            vessel_beam_m=query.vessel_beam_m,
            keel_clearance_m=keel_margin,
        )
        for bid in open_candidates
    }
    sp_scores = {
        bid: compute_shorepower_match_score(
            seg_snap.docs[bid],
            required_shorepower=query.required_shorepower,
            window_start=query.window_start,
            window_end=query.window_end,
            offline_tiers=tomb_evals[bid].offline_shorepower if bid in tomb_evals else (),
        )
        for bid in open_candidates
    }
    bm25_scores = compute_bm25_scores(
        snapshot=seg_snap,
        candidate_ids=open_candidates,
        query_terms=query_terms,
        k1=float(bm25_cfg.get("k1", 1.35)),
        b=float(bm25_cfg.get("b", 0.72)),
    )

    fused = fuse_multi_signal_scores(
        candidate_ids=open_candidates,
        draft_scores=draft_scores,
        shorepower_scores=sp_scores,
        bm25_scores=bm25_scores,
        weights=fusion_cfg.get("weights"),
        rrf_k=int(fusion_cfg.get("rrf_k", 60)),
        temperature=float(fusion_cfg.get("calibration_temperature", 1.0)),
    )

    ranked_ids = sorted(
        open_candidates,
        key=lambda bid: (-fused[bid]["rrf_score"], -fused[bid]["zscore_fused"], bid),
    )[: query.top_k]

    hits = tuple(
        BerthCandidateScore(
            berth_id=bid,
            pier=seg_snap.docs[bid].pier,
            draft_limit_m=seg_snap.docs[bid].draft_limit_m,
            loa_max_m=seg_snap.docs[bid].loa_max_m,
            beam_max_m=seg_snap.docs[bid].beam_max_m,
            shorepower=seg_snap.docs[bid].shorepower,
            draft_fit_raw=draft_scores[bid],
            shorepower_match_raw=sp_scores[bid],
            bm25_facility_raw=bm25_scores[bid],
            rrf_score=fused[bid]["rrf_score"],
            zscore_fused=fused[bid]["zscore_fused"],
            calibrated_prob=fused[bid]["calibrated_prob"],
            rank=idx,
        )
        for idx, bid in enumerate(ranked_ids, start=1)
    )

    return BerthSearchResponse(
        query_id=query.query_id,
        generation_id=gen_id,
        config_hash=config_hash,
        cache_status=cache_status,
        status_code=ReasonCode.OK,
        hits=hits,
        tombstoned_berths=closed_ids,
        total_candidates_checked=len(physical_candidates),
    )


def filter_physical_candidates(
    snapshot: SegmentSnapshot,
    *,
    min_draft_m: float,
    min_loa_m: float,
    min_beam_m: float,
    required_shorepower: str | None = None,
) -> list[str]:
    """Pure physical-dimension + shore-power posting filter over a segment snapshot."""
    if required_shorepower:
        base_ids = snapshot.shorepower_postings.get(required_shorepower, ())
    else:
        base_ids = tuple(sorted(snapshot.docs.keys()))

    matched: list[str] = []
    for berth_id in base_ids:
        doc = snapshot.docs.get(berth_id)
        if doc is None:
            continue
        if doc.draft_limit_m + 1e-9 < min_draft_m:
            continue
        if doc.loa_max_m + 1e-9 < min_loa_m:
            continue
        if doc.beam_max_m + 1e-9 < min_beam_m:
            continue
        matched.append(berth_id)
    return matched


def _filter_open(
    snapshot: TombstoneSnapshot | None,
    *,
    berth_ids: Iterable[str],
    window_start: int,
    window_end: int,
    required_shorepower: str,
) -> tuple[list[str], dict[str, Any]]:
    # Local import keeps the module graph explicit and avoids a module-level service cycle.
    from ..shorepower_tombstone.tombstone_bitmap import evaluate_berth_window

    open_ids: list[str] = []
    evaluations: dict[str, Any] = {}
    for berth_id in berth_ids:
        ev = evaluate_berth_window(snapshot, berth_id, window_start, window_end)
        evaluations[berth_id] = ev
        if ev.is_tombstoned:
            continue
        if required_shorepower and required_shorepower in ev.offline_shorepower:
            continue
        open_ids.append(berth_id)
    return open_ids, evaluations


def _aggregate_suite_report(
    *,
    generation_id: int,
    config_hash: str,
    k: int,
    per_query: list[EvalQueryResult],
) -> EvalSuiteReport:
    valid_rows = [r for r in per_query if r.status_code != ReasonCode.EMPTY_RELEVANT_SET]
    empty_rel_count = sum(1 for r in per_query if r.status_code == ReasonCode.EMPTY_RELEVANT_SET)
    tomb_empty_count = sum(1 for r in per_query if r.status_code == ReasonCode.ALL_BERTHS_TOMBSTONED)
    denom = len(valid_rows)
    macro_ndcg = (sum(r.ndcg_at_k for r in valid_rows) / denom) if denom > 0 else 0.0
    macro_mrr = (sum(r.mrr_at_k for r in valid_rows) / denom) if denom > 0 else 0.0
    macro_recall = (sum(r.recall_at_k for r in valid_rows) / denom) if denom > 0 else 0.0
    return EvalSuiteReport(
        generation_id=generation_id,
        config_hash=config_hash,
        k=k,
        total_queries=len(per_query),
        valid_queries=denom,
        empty_relevant_count=empty_rel_count,
        tombstoned_empty_count=tomb_empty_count,
        macro_ndcg=macro_ndcg,
        macro_mrr=macro_mrr,
        macro_recall=macro_recall,
        per_query=tuple(per_query),
    )
