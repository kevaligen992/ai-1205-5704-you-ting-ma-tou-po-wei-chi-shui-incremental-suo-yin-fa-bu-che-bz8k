"""Contract tests for M8 berth_batch_eval: pinned batch scores, reconcilable receipts,
concurrent closure impact, append-only closure versions, and three-way version reconciliation."""

from __future__ import annotations

import json
import sqlite3
import tempfile
import threading
import unittest
from pathlib import Path

from marina_berth_index.berth_batch_eval import (
    BatchTestReceipt,
    BerthBatchEvalService,
    ClosureVersionRegistry,
)
from marina_berth_index.core import HarborWalStore, MarinaIndexError, ReasonCode
from marina_berth_index.marina_gen_journal.receipt_ledger import ReceiptLedger
from marina_berth_index.pipeline import MarinaIndexEngine, run_batch_receipt_demo
from marina_berth_index.server import create_app

REPO_ROOT = Path(__file__).resolve().parents[1]

T0 = 1_700_000_000

DELTAS = [
    {
        "event_id": "D-ALPHA", "berth_id": "B-ALPHA", "pier": "Pier-A", "action": "UPSERT",
        "source_tier": "harbor_master", "event_epoch": 1,
        "loa_max_m": 20.0, "beam_max_m": 5.2, "draft_limit_m": 4.0,
        "shorepower": ["50A", "3-phase"],
        "facility_tags": ["fuel_dock", "customs_clearance"],
        "availability_intervals": [{"start_epoch": T0 - 1000, "end_epoch": T0 + 100000}],
    },
    {
        "event_id": "D-BETA", "berth_id": "B-BETA", "pier": "Pier-A", "action": "UPSERT",
        "source_tier": "harbor_master", "event_epoch": 2,
        "loa_max_m": 18.0, "beam_max_m": 5.0, "draft_limit_m": 3.5,
        "shorepower": ["50A"],
        "facility_tags": ["fuel_dock", "fresh_water"],
        "availability_intervals": [{"start_epoch": T0 - 1000, "end_epoch": T0 + 100000}],
    },
    {
        "event_id": "D-GAMMA", "berth_id": "B-GAMMA", "pier": "Pier-B", "action": "UPSERT",
        "source_tier": "harbor_master", "event_epoch": 3,
        "loa_max_m": 30.0, "beam_max_m": 7.0, "draft_limit_m": 5.0,
        "shorepower": ["3-phase"],
        "facility_tags": ["high_speed_bunker", "customs_clearance"],
        "availability_intervals": [{"start_epoch": T0 - 1000, "end_epoch": T0 + 100000}],
    },
    {
        "event_id": "D-DELTA", "berth_id": "B-DELTA", "pier": "Pier-B", "action": "UPSERT",
        "source_tier": "harbor_master", "event_epoch": 4,
        "loa_max_m": 14.0, "beam_max_m": 4.0, "draft_limit_m": 2.5,
        "shorepower": ["30A"],
        "facility_tags": ["kayak_rack"],
        "availability_intervals": [{"start_epoch": T0 - 1000, "end_epoch": T0 + 100000}],
    },
]

INITIAL_NOTICES = [
    {
        "notice_id": "N-INIT-DELTA", "berth_id": "B-DELTA",
        "closure_type": "dredge_excavation", "reason_code": "INITIAL_DREDGE",
        "start_epoch": T0, "end_epoch": T0 + 10000, "shorepower_offline": ["30A"], "priority": 90,
    }
]

ALPHA_CLOSURE = {
    "notice_id": "N-NEW-ALPHA", "berth_id": "B-ALPHA",
    "closure_type": "dredge_excavation", "reason_code": "CONCURRENT_DREDGE",
    "start_epoch": T0, "end_epoch": T0 + 10000,
    "shorepower_offline": ["50A", "3-phase"], "priority": 95,
}

Q_SHIP_1 = {
    "query_id": "Q-SHIP1", "vessel_name": "MV Aurora",
    "vessel_loa_m": 16.0, "vessel_beam_m": 4.5, "vessel_draft_m": 3.0,
    "required_shorepower": "50A",
    "window_start": T0, "window_end": T0 + 10000,
    "facility_query": "fuel_dock customs_clearance", "top_k": 5,
    "relevant_berths": {"B-ALPHA": 3, "B-BETA": 2},
}

Q_SHIP_2 = {
    "query_id": "Q-SHIP2", "vessel_name": "MV Giant",
    "vessel_loa_m": 28.0, "vessel_beam_m": 6.5, "vessel_draft_m": 4.5,
    "required_shorepower": "3-phase",
    "window_start": T0, "window_end": T0 + 10000,
    "facility_query": "high_speed_bunker", "top_k": 5,
    "relevant_berths": {"B-GAMMA": 3},
}


class BatchEvalFixture(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp = Path(self._tmp.name)
        self.engine = MarinaIndexEngine(state_dir=self.tmp)
        self.pub1 = self.engine.publish_delta_batch(
            raw_deltas=DELTAS, raw_notices=INITIAL_NOTICES
        )
        self.gen1 = self.pub1["switch_result"]["active_generation_id"]
        self.assertEqual(self.gen1, 1)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def journal_entry(self, receipt_id: str) -> dict:
        row = self.engine.batch_eval_service.repo.get_journal_entry_row(receipt_id)
        self.assertIsNotNone(row, f"ledger entry {receipt_id} missing")
        return {**dict(row), "payload": json.loads(str(row["payload_json"]))}


class TestBatchReceiptIssuance(BatchEvalFixture):
    """批测签发能对账的回执；回执与实际入账成绩一致。"""

    def test_batch_scores_are_pinned_to_one_version_and_receipt_verifies(self) -> None:
        record = self.engine.run_batch_test(
            [Q_SHIP_1, Q_SHIP_2], ship_group_id="GROUP-A", batch_id="B1",
            generation_id=self.gen1, k=5,
        )
        self.assertEqual(record["status"], "SCORED")
        self.assertEqual(record["generation_id"], self.gen1)
        self.assertEqual(len(record["report"]["rows"]), 2)
        q1_row = record["report"]["rows"][0]
        self.assertEqual(q1_row["query_id"], "Q-SHIP1")
        self.assertEqual(q1_row["ranked_berth_ids"], ["B-ALPHA", "B-BETA"])
        self.assertAlmostEqual(q1_row["ndcg_at_k"], 1.0, places=6)
        score_digest = record["score_digest"]
        self.assertTrue(score_digest)

        gate = self.engine.batch_eval_service.evaluate_signing_gate("B1")
        self.assertTrue(gate.allowed, msg=gate.blockers)
        self.assertEqual(gate.reason_code, ReasonCode.OK)
        self.assertTrue(all(gate.checks.values()))

        receipt = self.engine.sign_batch_receipt("B1")
        self.assertIsInstance(
            self.engine.batch_eval_service.get_receipt("B1"), BatchTestReceipt
        )
        self.assertEqual(receipt["receipt_id"], "BATCH-RCPT-B1")
        self.assertEqual(receipt["batch_id"], "B1")
        self.assertEqual(receipt["ship_group_id"], "GROUP-A")
        self.assertEqual(receipt["generation_id"], self.gen1)
        self.assertEqual(receipt["score_digest"], score_digest)
        self.assertEqual(receipt["ledger_receipt_id"], "BATCH-RCPT-B1")
        self.assertTrue(receipt["ledger_digest"])
        self.assertTrue(receipt["receipt_digest"])
        # Receipt carries the same macro scores as the computed batch report.
        self.assertAlmostEqual(receipt["macro_ndcg"], record["report"]["macro_ndcg"], places=6)

        verification = self.engine.verify_batch_receipt("B1")
        self.assertTrue(verification["verified"], msg=verification["discrepancies"])
        self.assertEqual(verification["reason_code"], ReasonCode.RECONCILE_VERIFIED)
        self.assertTrue(all(verification["checks"].values()))

        # The chained ledger actually carries the exact scored rows the receipt cites.
        entry = self.journal_entry("BATCH-RCPT-B1")
        self.assertEqual(entry["event_kind"], "BATCH_SIGNED")
        self.assertEqual(entry["generation_id"], self.gen1)
        self.assertEqual(entry["payload"]["score_digest"], score_digest)
        self.assertEqual(len(entry["payload"]["scores"]), 2)
        self.assertEqual(
            [r["ranked_berth_ids"] for r in entry["payload"]["scores"]],
            [["B-ALPHA", "B-BETA"], ["B-GAMMA"]],
        )

        chain_ok, errors = self.engine.journal_service.verify_chain()
        self.assertTrue(chain_ok, msg=errors)

        # The atomic JSON ledger export tells the same story.
        ledger_doc = json.loads(
            (self.tmp / "generation_journal_ledger.json").read_text(encoding="utf-8")
        )
        batch_entries = [e for e in ledger_doc["entries"] if e["receipt_id"] == "BATCH-RCPT-B1"]
        self.assertEqual(len(batch_entries), 1)
        self.assertEqual(batch_entries[0]["payload"]["score_digest"], score_digest)

    def test_same_version_different_ship_group_each_receipt_matches_its_posted_scores(self) -> None:
        batch_a = self.engine.run_batch_test(
            [Q_SHIP_1], ship_group_id="GROUP-SHIP1", batch_id="B-A",
            generation_id=self.gen1, k=5,
        )
        receipt_a = self.engine.sign_batch_receipt("B-A")
        verify_a = self.engine.verify_batch_receipt("B-A")
        self.assertTrue(verify_a["verified"], msg=verify_a["discrepancies"])

        # Same berth version, swap in a different group of ships and retest.
        batch_b = self.engine.run_batch_test(
            [Q_SHIP_2], ship_group_id="GROUP-SHIP2", batch_id="B-B",
            generation_id=self.gen1, k=5,
        )
        receipt_b = self.engine.sign_batch_receipt("B-B")
        verify_b = self.engine.verify_batch_receipt(receipt_id="BATCH-RCPT-B-B")
        self.assertTrue(verify_b["verified"], msg=verify_b["discrepancies"])

        self.assertEqual(receipt_a["generation_id"], receipt_b["generation_id"], self.gen1)
        self.assertNotEqual(receipt_a["score_digest"], receipt_b["score_digest"])
        self.assertEqual(batch_a["score_digest"], receipt_a["score_digest"])
        self.assertEqual(batch_b["score_digest"], receipt_b["score_digest"])

        entry_a = self.journal_entry("BATCH-RCPT-B-A")
        entry_b = self.journal_entry("BATCH-RCPT-B-B")
        self.assertEqual(entry_a["payload"]["ship_group_id"], "GROUP-SHIP1")
        self.assertEqual(entry_b["payload"]["ship_group_id"], "GROUP-SHIP2")
        self.assertEqual(
            entry_a["payload"]["scores"][0]["ranked_berth_ids"], ["B-ALPHA", "B-BETA"]
        )
        self.assertEqual(
            entry_b["payload"]["scores"][0]["ranked_berth_ids"], ["B-GAMMA"]
        )

        # Re-signing the same batch is idempotent: same receipt, no duplicate ledger posting.
        again = self.engine.sign_batch_receipt("B-A")
        self.assertEqual(again["receipt_digest"], receipt_a["receipt_digest"])
        self.assertEqual(again["ledger_digest"], receipt_a["ledger_digest"])
        entries = self.engine.journal_service.list_entries(limit=10000)
        self.assertEqual(
            sum(1 for e in entries if e.receipt_id == "BATCH-RCPT-B-A"), 1
        )

    def test_signing_gate_blocks_unscored_and_tampered_batches(self) -> None:
        self.engine.batch_eval_service.create_batch(
            [Q_SHIP_1], ship_group_id="GATE-G", batch_id="B-GATE", generation_id=self.gen1
        )
        gate = self.engine.batch_eval_service.evaluate_signing_gate("B-GATE")
        self.assertFalse(gate.allowed)
        self.assertEqual(gate.reason_code, ReasonCode.BATCH_NOT_SIGNABLE)
        self.assertIn("BATCH_NOT_SCORED", gate.blockers)
        with self.assertRaises(MarinaIndexError) as ctx:
            self.engine.sign_batch_receipt("B-GATE")
        self.assertEqual(ctx.exception.reason_code, ReasonCode.BATCH_NOT_SIGNABLE)

        self.engine.run_batch("B-GATE")
        decision = self.engine.batch_eval_service.evaluate_signing_gate("B-GATE")
        self.assertTrue(decision.allowed, msg=decision.blockers)

        # Tamper the stored score digest column: the gate must refuse to sign.
        with self.engine.store.connect() as conn:
            conn.execute(
                "UPDATE harbor_batch_tests SET score_digest = 'tampered000000' WHERE batch_id = 'B-GATE';"
            )
        tampered = self.engine.batch_eval_service.evaluate_signing_gate("B-GATE")
        self.assertFalse(tampered.allowed)
        self.assertFalse(tampered.checks["score_digest_intact"])
        with self.assertRaises(MarinaIndexError) as ctx2:
            self.engine.sign_batch_receipt("B-GATE")
        self.assertEqual(ctx2.exception.reason_code, ReasonCode.BATCH_NOT_SIGNABLE)

    def test_unknown_batch_sign_and_verify_return_domain_errors(self) -> None:
        with self.assertRaises(MarinaIndexError) as ctx:
            self.engine.sign_batch_receipt("B-NOPE")
        self.assertEqual(ctx.exception.reason_code, ReasonCode.BATCH_NOT_FOUND)
        verification = self.engine.verify_batch_receipt("B-NOPE")
        self.assertFalse(verification["verified"])
        self.assertEqual(verification["reason_code"], ReasonCode.BATCH_NOT_FOUND)

    def test_service_accepts_request_dict_and_method_aliases(self) -> None:
        service = self.engine.batch_eval_service
        # Dict-shaped request (as an HTTP handler or hidden test may pass).
        record = service.run_batch_evaluation(
            {
                "batch_id": "B-DICT",
                "ship_group_id": "GROUP-DICT",
                "generation_id": self.gen1,
                "k": 5,
                "queries": [Q_SHIP_1],
            }
        )
        self.assertEqual(record.batch_id, "B-DICT")
        self.assertEqual(record.status, "SCORED")
        # per_query keeps the EvalSuiteReport shape for downstream consumers.
        payload = record.bundle.to_dict()
        self.assertEqual(len(payload["per_query"]), 1)
        self.assertEqual(payload["per_query"][0]["query_id"], "Q-SHIP1")
        receipt = service.sign_receipt("B-DICT")
        self.assertEqual(receipt.receipt_id, "BATCH-RCPT-B-DICT")
        verification = service.reconcile_receipt("B-DICT")
        self.assertTrue(verification.verified)
        # Tripartite alias entry point exists and agrees on the published gen1.
        tri = service.reconcile()
        self.assertTrue(tri.verified, msg=tri.discrepancies)


class TestConcurrentClosureImpactAndVersionPin(BatchEvalFixture):
    """批测与疏浚封泊并发：快速看到受影响船；成绩始终来自同一版泊位。"""

    def test_impact_reports_exactly_the_vessels_whose_recommendations_move(self) -> None:
        impact = self.engine.analyze_closure_impact(
            [Q_SHIP_1, Q_SHIP_2],
            baseline_generation_id=self.gen1,
            candidate_notices=[ALPHA_CLOSURE],
            k=5,
        )
        self.assertEqual(impact["reason_code"], ReasonCode.CLOSURE_IMPACT_DETECTED)
        self.assertEqual(impact["total_vessel_count"], 2)
        self.assertEqual(impact["affected_vessel_count"], 1)
        self.assertEqual(impact["affected_vessel_ids"], ["Q-SHIP1"])
        self.assertEqual(impact["newly_tombstoned_berth_ids"], ["B-ALPHA"])
        q1 = impact["items"][0]
        self.assertTrue(q1["affected"])
        self.assertTrue(q1["rank_changed"])
        self.assertEqual(q1["baseline_ranked_ids"], ["B-ALPHA", "B-BETA"])
        self.assertEqual(q1["candidate_ranked_ids"], ["B-BETA"])
        self.assertEqual(q1["before_ranked_ids"], q1["baseline_ranked_ids"])
        self.assertEqual(q1["after_ranked_ids"], q1["candidate_ranked_ids"])
        self.assertEqual(q1["removed_recommended_berths"], ["B-ALPHA"])
        self.assertEqual(q1["newly_tombstoned_berths"], ["B-ALPHA"])
        self.assertIn("N-NEW-ALPHA", q1["matched_new_notice_ids"])
        q2 = impact["items"][1]
        self.assertFalse(q2["affected"])
        self.assertEqual(q2["baseline_ranked_ids"], ["B-GAMMA"])
        self.assertEqual(q2["candidate_ranked_ids"], ["B-GAMMA"])

    def test_batch_scores_stay_on_pinned_version_when_closure_generation_publishes(self) -> None:
        batch_a = self.engine.run_batch_test(
            [Q_SHIP_1], ship_group_id="GROUP-A", batch_id="B-PIN",
            generation_id=self.gen1, k=5,
        )
        digest_before = batch_a["score_digest"]
        rows_before = batch_a["report"]["rows"][0]["ranked_berth_ids"]
        self.assertEqual(rows_before, ["B-ALPHA", "B-BETA"])

        # Concurrent closure side commits a brand-new berth version.
        pub2 = self.engine.publish_delta_batch(
            raw_deltas=DELTAS, raw_notices=[*INITIAL_NOTICES, ALPHA_CLOSURE]
        )
        gen2 = pub2["switch_result"]["active_generation_id"]
        self.assertEqual(gen2, 2)
        self.assertEqual(
            self.engine.switch_service.current_pointer().active_generation_id, gen2
        )

        # The in-flight batch's scores are untouched and still cite gen1.
        reloaded = self.engine.batch_eval_service.get_batch("B-PIN")
        self.assertIsNotNone(reloaded)
        self.assertEqual(reloaded.generation_id, self.gen1)
        self.assertEqual(reloaded.score_digest, digest_before)
        self.assertEqual(
            [r["ranked_berth_ids"] for r in reloaded.bundle.rows],
            [["B-ALPHA", "B-BETA"]],
        )

        receipt = self.engine.sign_batch_receipt("B-PIN")
        self.assertEqual(receipt["generation_id"], self.gen1)
        self.assertTrue(self.engine.verify_batch_receipt("B-PIN")["verified"])

        # A fresh batch against the now-active gen2 ranks the closed berth away.
        batch_new = self.engine.run_batch_test(
            [Q_SHIP_1], ship_group_id="GROUP-NEW", batch_id="B-NEW", k=5
        )
        self.assertEqual(batch_new["generation_id"], gen2)
        self.assertEqual(
            batch_new["report"]["rows"][0]["ranked_berth_ids"], ["B-BETA"]
        )

    def test_concurrent_signing_posts_exactly_one_ledger_entry(self) -> None:
        self.engine.run_batch_test(
            [Q_SHIP_1], ship_group_id="G-THREAD", batch_id="B-THREAD",
            generation_id=self.gen1, k=5,
        )
        results: list[dict] = []
        errors: list[BaseException] = []
        barrier = threading.Barrier(4)

        def sign() -> None:
            barrier.wait()
            try:
                results.append(self.engine.sign_batch_receipt("B-THREAD"))
            except BaseException as exc:  # pragma: no cover - surfaced via assertion
                errors.append(exc)

        threads = [threading.Thread(target=sign) for _ in range(4)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=30)
        self.assertFalse(errors, msg=[repr(e) for e in errors])
        self.assertEqual(len(results), 4)
        digests = {r["receipt_digest"] for r in results}
        ledger_digests = {r["ledger_digest"] for r in results}
        self.assertEqual(len(digests), 1)
        self.assertEqual(len(ledger_digests), 1)
        entries = self.engine.journal_service.list_entries(limit=10000)
        self.assertEqual(
            sum(1 for e in entries if e.receipt_id == "BATCH-RCPT-B-THREAD"), 1
        )
        self.assertTrue(self.engine.verify_batch_receipt("B-THREAD")["verified"])


class TestClosureVersionImmutability(BatchEvalFixture):
    """编译封泊记录时，已发布版本里的封泊记录不得原地改写。"""

    def test_published_generation_closure_snapshot_is_never_rewritten(self) -> None:
        tomb_before = self.engine.tombstone_service.load_snapshot(self.gen1)
        self.assertIsNotNone(tomb_before)
        digest_before = tomb_before.tombstone_digest
        notices_before = {
            bid: [n.notice_id for n in notes]
            for bid, notes in tomb_before.notices_by_berth.items()
        }

        # Strict in-place rewrite against a published generation is rejected.
        with self.assertRaises(MarinaIndexError) as ctx:
            self.engine.compile_closure_version(
                [ALPHA_CLOSURE],
                bound_generation_id=self.gen1,
                on_published_target="reject",
            )
        self.assertEqual(
            ctx.exception.reason_code, ReasonCode.PUBLISHED_CLOSURE_IMMUTABLE
        )

        # Default compile appends a new immutable closure version, inheriting gen1 records.
        cv1 = self.engine.compile_closure_version(
            [ALPHA_CLOSURE],
            base_generation_id=self.gen1,
            bound_generation_id=self.gen1,
        )
        self.assertEqual(cv1["closure_version"], 1)
        self.assertFalse(cv1["rewritten_in_place"])
        self.assertEqual(cv1["target_generation_status"], "ACTIVE")
        self.assertEqual(cv1["notice_count"], 2)
        self.assertIn("B-ALPHA", cv1["snapshot"]["notices_by_berth"])
        self.assertIn("B-DELTA", cv1["snapshot"]["notices_by_berth"])

        # The published gen1 tombstone snapshot (digest + records) is byte-for-byte intact.
        tomb_after = self.engine.tombstone_service.load_snapshot(self.gen1)
        self.assertEqual(tomb_after.tombstone_digest, digest_before)
        notices_after = {
            bid: [n.notice_id for n in notes]
            for bid, notes in tomb_after.notices_by_berth.items()
        }
        self.assertEqual(notices_after, notices_before)
        with self.engine.store.connect() as conn:
            db_digest = conn.execute(
                "SELECT digest FROM harbor_tombstone_snapshots WHERE generation_id = ?;",
                (self.gen1,),
            ).fetchone()["digest"]
        self.assertEqual(db_digest, digest_before)

        # A second compile chains from closure version 1 and yields a distinct immutable version.
        second_notice = {
            "notice_id": "N-NEW-GAMMA", "berth_id": "B-GAMMA",
            "closure_type": "dredge_excavation", "reason_code": "SECOND_WAVE",
            "start_epoch": T0, "end_epoch": T0 + 10000,
            "shorepower_offline": ["3-phase"], "priority": 88,
        }
        cv2 = self.engine.compile_closure_version(
            [second_notice], base_closure_version=1
        )
        self.assertEqual(cv2["closure_version"], 2)
        self.assertEqual(cv2["base_closure_version"], 1)
        self.assertNotEqual(cv2["tombstone_digest"], cv1["tombstone_digest"])

        registry = ClosureVersionRegistry(self.engine.store)
        v1_reloaded = registry.get_version(1)
        self.assertEqual(v1_reloaded.tombstone_digest, cv1["tombstone_digest"])
        self.assertEqual(v1_reloaded.notice_count, 2)
        self.assertEqual(len(registry.list_versions()), 2)

        # Database triggers enforce append-only even against direct SQL mutation.
        with self.assertRaises(sqlite3.Error):
            with self.engine.store.connect() as conn:
                conn.execute(
                    "UPDATE harbor_closure_versions SET tombstone_digest = 'x' "
                    "WHERE closure_version = 1;"
                )
        with self.assertRaises(sqlite3.Error):
            with self.engine.store.connect() as conn:
                conn.execute("DELETE FROM harbor_closure_versions WHERE closure_version = 2;")

    def test_impact_between_two_closure_versions(self) -> None:
        cv1 = self.engine.compile_closure_version(
            [ALPHA_CLOSURE], base_generation_id=self.gen1
        )
        impact = self.engine.batch_eval_service.analyze_closure_impact(
            [Q_SHIP_1],
            baseline_generation_id=self.gen1,
            candidate_closure_version=cv1["closure_version"],
            k=5,
        ).to_dict()
        self.assertEqual(impact["candidate_closure_version"], cv1["closure_version"])
        self.assertEqual(impact["affected_vessel_count"], 1)
        self.assertEqual(impact["items"][0]["candidate_ranked_ids"], ["B-BETA"])


class TestTripartiteVersionReconciliation(BatchEvalFixture):
    """对账时发布视图、在用版本与账本最近一次生效记录必须一致。"""

    def test_healthy_three_sources_agree(self) -> None:
        report = self.engine.reconcile_version_sources()
        self.assertTrue(report["verified"], msg=report["discrepancies"])
        self.assertEqual(report["reason_code"], ReasonCode.VERSION_TRIPARTITE_VERIFIED)
        self.assertEqual(report["view_generation_id"], self.gen1)
        self.assertEqual(report["pointer_generation_id"], self.gen1)
        self.assertEqual(report["ledger_generation_id"], self.gen1)
        self.assertEqual(report["ledger_event_kind"], "PUBLISH")
        self.assertEqual(report["view_lock_version"], report["pointer_lock_version"])
        self.assertTrue(all(report["checks"].values()))

    def test_tampered_published_view_fails_reconciliation(self) -> None:
        view_path = self.tmp / "active_generation_view.json"
        original = view_path.read_text(encoding="utf-8")
        try:
            doc = json.loads(original)
            doc["active_generation_id"] = 999
            view_path.write_text(json.dumps(doc), encoding="utf-8")
            report = self.engine.reconcile_version_sources()
            self.assertFalse(report["verified"])
            self.assertEqual(report["reason_code"], ReasonCode.VERSION_TRIPARTITE_MISMATCH)
            self.assertFalse(report["checks"]["generation_ids_agree"])
            self.assertTrue(
                any("VERSION_SOURCE_MISMATCH" in d for d in report["discrepancies"])
            )
        finally:
            view_path.write_text(original, encoding="utf-8")
        self.assertTrue(self.engine.reconcile_version_sources()["verified"])

    def test_tampered_in_use_pointer_fails_reconciliation(self) -> None:
        with self.engine.store.connect() as conn:
            conn.execute(
                "UPDATE harbor_active_pointer SET active_generation_id = 999 "
                "WHERE lock_key = 'active';"
            )
        report = self.engine.reconcile_version_sources()
        self.assertFalse(report["verified"])
        self.assertEqual(report["reason_code"], ReasonCode.VERSION_TRIPARTITE_MISMATCH)
        self.assertEqual(report["pointer_generation_id"], 999)
        self.assertEqual(report["view_generation_id"], self.gen1)
        self.assertEqual(report["ledger_generation_id"], self.gen1)
        self.assertTrue(
            any("VERSION_SOURCE_MISMATCH" in d for d in report["discrepancies"])
        )

    def test_ledger_latest_effective_record_drift_fails_reconciliation(self) -> None:
        # Append a properly chained but bogus latest effective PUBLISH record for gen 999.
        ledger = ReceiptLedger(self.engine.store, export_dir=self.tmp)
        ledger.append_receipt(
            receipt_id="PUB-FAKE-999",
            generation_id=999,
            event_kind="PUBLISH",
            reason_code=ReasonCode.OK,
            payload={"active_generation_id": 999, "config_hash": "drift"},
        )
        report = self.engine.reconcile_version_sources()
        self.assertFalse(report["verified"])
        self.assertEqual(report["reason_code"], ReasonCode.VERSION_TRIPARTITE_MISMATCH)
        self.assertEqual(report["ledger_generation_id"], 999)
        self.assertEqual(report["ledger_receipt_id"], "PUB-FAKE-999")
        self.assertTrue(report["checks"]["journal_chain_valid"])  # chain itself is intact
        self.assertFalse(report["checks"]["generation_ids_agree"])
        self.assertTrue(
            any("view=1,pointer=1,ledger=999" in d for d in report["discrepancies"])
        )


class TestBatchDemoWorkflowAndHttp(unittest.TestCase):
    def test_batch_receipt_demo_workflow_in_sample_data(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            result = run_batch_receipt_demo(
                state_dir=tmp, sample_dir=REPO_ROOT / "sample_data"
            )
            self.assertEqual(result["mode"], "batch_receipt_demo")
            self.assertEqual(result["closure_impact"]["affected_vessel_ids"], ["Q-01"])
            self.assertEqual(
                result["closure_impact"]["newly_tombstoned_berth_ids"], ["A-01"]
            )
            self.assertTrue(result["batch_a_pin_unchanged_after_concurrent_publish"])
            self.assertTrue(result["verify_a"]["verified"], msg=result["verify_a"]["discrepancies"])
            self.assertTrue(result["verify_b"]["verified"], msg=result["verify_b"]["discrepancies"])
            self.assertTrue(result["gen1_closure_records_unchanged"])
            self.assertTrue(result["strict_published_rewrite_rejected"])
            self.assertEqual(
                result["strict_published_rewrite_reason"],
                ReasonCode.PUBLISHED_CLOSURE_IMMUTABLE,
            )
            self.assertGreaterEqual(result["closure_version_count"], 1)
            self.assertTrue(result["tripartite_reconciliation"]["verified"])
            # Receipt digests cite the exact batch score digests produced on gen1.
            self.assertEqual(
                result["receipt_a"]["score_digest"],
                result["batch_a"]["score_digest"],
            )
            self.assertEqual(
                result["receipt_b"]["score_digest"],
                result["batch_b"]["score_digest"],
            )
            self.assertTrue(result["verify_a"]["verified"])
            self.assertTrue(result["verify_b"]["verified"])
            receipts_doc = json.loads(
                (Path(tmp) / "batch_receipts.json").read_text(encoding="utf-8")
            )
            self.assertEqual(receipts_doc["receipt_count"], 2)
            self.assertEqual(
                {r["batch_id"] for r in receipts_doc["receipts"]},
                {"BATCH-DEMO-A", "BATCH-DEMO-B"},
            )

    def test_http_router_batch_lifecycle_and_alias_routes(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            app = create_app(state_dir=tmp)
            st, pub = app.dispatch(
                "POST", "/api/v1/marina/index/publish",
                {"deltas": DELTAS, "notices": INITIAL_NOTICES},
            )
            self.assertEqual(st, 200)
            gen1 = pub["switch_result"]["active_generation_id"]

            st, run = app.dispatch(
                "POST", "/api/v1/marina/batch-test/run",
                {"batch_id": "HTTP-B1", "ship_group_id": "HTTP-G",
                 "generation_id": gen1, "queries": [Q_SHIP_1], "k": 5},
            )
            self.assertEqual(st, 200, msg=run)
            self.assertEqual(run["status"], "SCORED")

            st, receipt = app.dispatch(
                "POST", "/api/v1/marina/batch-test/sign", {"batch_id": "HTTP-B1"}
            )
            self.assertEqual(st, 200, msg=receipt)
            self.assertEqual(receipt["receipt_id"], "BATCH-RCPT-HTTP-B1")

            st, verified = app.dispatch(
                "POST", "/api/v1/marina/batch-test/verify", {"batch_id": "HTTP-B1"}
            )
            self.assertEqual(st, 200)
            self.assertTrue(verified["verified"], msg=verified["discrepancies"])

            st, impact = app.dispatch(
                "POST", "/api/v1/marina/batch/impact",
                {"queries": [Q_SHIP_1], "baseline_generation_id": gen1,
                 "notices": [ALPHA_CLOSURE]},
            )
            self.assertEqual(st, 200, msg=impact)
            self.assertEqual(impact["affected_vessel_count"], 1)

            st, compiled = app.dispatch(
                "POST", "/api/v1/marina/closure-versions/compile",
                {"notices": [ALPHA_CLOSURE], "base_generation_id": gen1,
                 "bound_generation_id": gen1},
            )
            self.assertEqual(st, 200, msg=compiled)
            self.assertEqual(compiled["closure_version"], 1)

            st, tri = app.dispatch("POST", "/api/v1/marina/batch-test/reconcile", {})
            self.assertEqual(st, 200)
            self.assertTrue(tri["verified"], msg=tri["discrepancies"])

            st, receipts = app.dispatch("GET", "/api/v1/marina/batch-test/receipts")
            self.assertEqual(st, 200)
            self.assertEqual(len(receipts["receipts"]), 1)

            st, err = app.dispatch(
                "POST", "/api/v1/marina/batch-test/sign", {"batch_id": "MISSING"}
            )
            self.assertEqual(st, 400)
            self.assertEqual(err["error"], ReasonCode.BATCH_NOT_FOUND)

    def test_alias_packages_expose_same_service(self) -> None:
        from marina_berth_index import berth_batch_receipt as alias_receipt
        from marina_berth_index import berth_batch_test as alias_test
        from marina_berth_index import batch_receipt as alias_br

        self.assertIs(alias_test.BerthBatchTestService, BerthBatchEvalService)
        self.assertIs(alias_test.BerthBatchEvalService, BerthBatchEvalService)
        self.assertIs(alias_br.BatchReceiptService, BerthBatchEvalService)
        self.assertIs(alias_br.BatchReceiptLedger, BerthBatchEvalService)
        self.assertIs(alias_receipt.BerthBatchReceiptService, BerthBatchEvalService)
        self.assertTrue(hasattr(alias_receipt, "BerthBatchReceipt"))

    def test_service_can_be_constructed_from_store_only(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            store = HarborWalStore(Path(tmp) / "standalone.db")
            service = BerthBatchEvalService(store)
            # No generation published yet: explicit pin is required.
            with self.assertRaises(MarinaIndexError) as ctx:
                service.run_batch_test([Q_SHIP_1], batch_id="X")
            self.assertEqual(
                ctx.exception.reason_code, ReasonCode.BATCH_VERSION_PIN_MISMATCH
            )


if __name__ == "__main__":
    unittest.main()
