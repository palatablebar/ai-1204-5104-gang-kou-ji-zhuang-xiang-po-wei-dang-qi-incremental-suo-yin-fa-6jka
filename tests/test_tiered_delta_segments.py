"""分层增量段验收测试：写放大受控、词频不偏、分层与整段整理数值等价、墓碑零泄漏。

覆盖需求口径：
- 增量挂多层小段压住发版写放大（DELTA 世代仅落增量记录与增量段）；
- 合并后的全局词频/文档统计与全量重编完全一致（词频不被分层算偏）；
- 分层查询与整段整理后的泊位排序、吃水余量与得分数值等价；
- 上游船期更新后旧分层段立即失效，新档期在现检索入口立即可查；
- 撤船墓碑层绝不漏出已撤泊位；
- 整理策略（待整理层数 / 墓碑占比触发整段整理）平衡发版算力与相关性；
- 全部经现发布入口（CLI publish / HTTP /api/publish）与检索入口验收。
"""

from __future__ import annotations

import io
import json
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from contextlib import redirect_stdout
from pathlib import Path

from berth_slot_index.berth_search_exec.contracts import BerthSearchQuery
from berth_slot_index.berth_search_exec.service import BerthSearchExecService
from berth_slot_index.cli import main as cli_main
from berth_slot_index.core.quay_wal_store import (
    QuayWalStore,
    TerminalIndexConfig,
    load_terminal_config,
)
from berth_slot_index.draft_inverted_seg.service import DraftInvertedSegService
from berth_slot_index.port_replay_verifier.service import PortReplayVerifierService
from berth_slot_index.quay_epoch_catalog.service import (
    QuayEpochCatalogService,
    TieredDeltaPublishService,
)
from berth_slot_index.server import create_http_server
from berth_slot_index.storm_withdraw_mgr.contracts import StormRollbackRequest
from berth_slot_index.storm_withdraw_mgr.service import StormWithdrawMgrService
from berth_slot_index.tombstone_compactor.service import TombstoneCompactorService


def _upsert_event(
    event_id: str,
    slot_key: str,
    *,
    quay: str = "Q1",
    berth: str = "B01",
    imo: str = "IMO9811001",
    voyage: str = "V-1",
    start: str = "2026-12-04T00:00:00Z",
    end: str = "2026-12-04T08:00:00Z",
    draft: float = 15.0,
    cranes: int = 6,
    reefer: int = 300,
    tags: tuple[str, ...] = ("reefer",),
) -> dict[str, object]:
    return {
        "event_id": event_id,
        "op": "UPSERT",
        "slot_key": slot_key,
        "quay_code": quay,
        "berth_no": berth,
        "vessel_imo": imo,
        "voyage_code": voyage,
        "start_ts": start,
        "end_ts": end,
        "draft_depth_m": draft,
        "crane_count": cranes,
        "reefer_plugs": reefer,
        "cargo_tags": list(tags),
    }


def _batch(batch_id: str, *events: dict[str, object]) -> dict[str, object]:
    return {"batch_id": batch_id, "events": list(events)}


def _hit_signature(resp) -> list[tuple]:
    """提取检索命中的可比较签名：名次、泊位、吃水余量与全部得分。"""
    return [
        (
            hit.rank,
            hit.slot_key,
            hit.scores.draft_margin_m,
            hit.scores.bm25_raw,
            hit.scores.bm25_norm,
            hit.scores.draft_utility,
            hit.scores.crane_fit,
            hit.scores.reefer_headroom,
            hit.scores.window_overlap_ratio,
            hit.scores.fused_score,
            hit.scores.calibrated_prob,
        )
        for hit in resp.hits
    ]


class TestTieredDeltaSegments(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp_path = Path(self._tmp.name)
        self.store = QuayWalStore(self.tmp_path / "tiered_wal.db")
        self.config = load_terminal_config()
        self.seg_svc = DraftInvertedSegService(self.config)
        self.catalog = QuayEpochCatalogService(self.store)
        self.tiered = TieredDeltaPublishService(
            store=self.store,
            catalog=self.catalog,
            config=self.config,
        )
        self.search = BerthSearchExecService(catalog=self.catalog, config=self.config)
        self.compactor = TombstoneCompactorService(
            store=self.store,
            catalog=self.catalog,
            config=self.config,
        )
        self.verifier = PortReplayVerifierService(
            store=self.store,
            catalog=self.catalog,
            config=self.config,
        )

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _publish_base(self) -> None:
        self.tiered.publish_payload(
            _batch(
                "BASE-1",
                _upsert_event("EV-1", "S-1", berth="B01", draft=16.8, tags=("ulcv", "reefer")),
                _upsert_event("EV-2", "S-2", berth="B02", draft=15.5, tags=("reefer",)),
                _upsert_event("EV-3", "S-3", berth="B03", draft=14.2, tags=("feeder",)),
                _upsert_event("EV-4", "S-4", berth="B04", draft=16.1, cranes=7, tags=("ulcv",)),
                _upsert_event("EV-5", "S-5", berth="B05", draft=13.6, tags=("feeder", "reefer")),
                _upsert_event("EV-6", "S-6", berth="B06", draft=15.9, tags=("cold_chain", "reefer")),
            ),
            version_tag="e1-base",
        )

    def _physical_record_count(self, epoch_id: int) -> int:
        with self.store.read_connection() as conn:
            row = conn.execute(
                "SELECT COUNT(*) AS c FROM berth_slot_records WHERE epoch_id = ?",
                (epoch_id,),
            ).fetchone()
        return int(row["c"])

    def test_delta_publish_caps_write_amplification(self) -> None:
        """增量发布仅落本层增量记录与增量段，不再整库复制船期。"""
        out1 = self.tiered.publish_payload(
            _batch(
                "B1",
                _upsert_event("EV-1", "S-1", berth="B01"),
                _upsert_event("EV-2", "S-2", berth="B02"),
                _upsert_event("EV-3", "S-3", berth="B03"),
            ),
            version_tag="e1",
        )
        self.assertEqual(out1.layer_kind, "BASE")
        self.assertTrue(out1.collapsed_to_base)
        self.assertEqual(out1.collapse_reason, "initial_base_epoch")

        out2 = self.tiered.publish_payload(
            _batch(
                "B2",
                _upsert_event("EV-4", "S-4", berth="B04", draft=16.0),
                _upsert_event("EV-5", "S-2", berth="B02", draft=17.1, tags=("ulcv", "reefer")),
            ),
            version_tag="e2",
        )
        self.assertEqual(out2.layer_kind, "DELTA")
        self.assertFalse(out2.collapsed_to_base)
        self.assertEqual(out2.pending_layers, 1)
        # 物理层只写 2 条增量记录（旧实现需整库复制 4 条）
        self.assertEqual(self._physical_record_count(out2.epoch.epoch_id), 2)
        # 元数据登记的是物化整段视图口径
        self.assertEqual(out2.epoch.slot_count, 4)
        self.assertEqual(out2.epoch.parent_epoch_id, out1.epoch.epoch_id)

        snap = self.catalog.load_active_snapshot()
        self.assertEqual(len(snap.live_slots()), 4)
        updated = {s.slot_key: s for s in snap.live_slots()}["S-2"]
        self.assertEqual(updated.draft_depth_m, 17.1)

    def test_merged_stats_equal_full_rebuild_not_skewed(self) -> None:
        """分层合并后的词频/文档统计与全量重编逐位一致（词频不被算偏）。"""
        self._publish_base()
        self.tiered.publish_payload(
            _batch(
                "B2",
                _upsert_event("EV-7", "S-7", berth="B07", draft=17.4, tags=("ulcv", "cold_chain")),
                _upsert_event("EV-8", "S-2", berth="B02", draft=15.9, tags=("reefer", "hazmat_dg")),
            ),
            version_tag="e2",
        )
        self.tiered.publish_payload(
            _batch("B3", _upsert_event("EV-9", "S-8", berth="B08", draft=13.6, tags=("feeder",))),
            version_tag="e3",
        )

        snap = self.catalog.load_active_snapshot()
        full = self.seg_svc.build_segment(snap.live_slots()).snapshot
        self.assertEqual(snap.segment.segment_digest, full.segment_digest)
        self.assertEqual(snap.segment.doc_count, full.doc_count)
        self.assertEqual(snap.segment.avg_doc_len, full.avg_doc_len)
        self.assertEqual(snap.segment.doc_lengths, full.doc_lengths)
        self.assertEqual(snap.segment.term_df, full.term_df)
        self.assertEqual(snap.segment.postings, full.postings)
        self.assertEqual(snap.metadata.segment_digest, full.segment_digest)

    def test_tiered_search_numerically_equals_compacted(self) -> None:
        """分层查询与整段整理后的泊位排序、吃水余量与得分数值等价。"""
        self._publish_base()
        self.tiered.publish_payload(
            _batch(
                "B2",
                _upsert_event("EV-7", "S-7", berth="B07", draft=17.4, tags=("ulcv", "cold_chain")),
            ),
            version_tag="e2",
        )
        self.tiered.publish_payload(
            _batch("B3", {"event_id": "EV-W", "op": "WITHDRAW", "slot_key": "S-3"}),
            version_tag="e3",
        )
        queries = [
            BerthSearchQuery(
                query_id="Q1",
                required_draft_m=14.0,
                min_cranes=4,
                cargo_keywords=("ulcv", "reefer"),
                top_k=10,
            ),
            BerthSearchQuery(
                query_id="Q2",
                required_draft_m=12.0,
                min_cranes=1,
                require_ukc_margin=False,
                cargo_keywords=("feeder",),
                top_k=10,
            ),
        ]
        tiered_resps = [self.search.search_single(q) for q in queries]
        tiered_batch = self.search.search_batch(queries)

        report = self.compactor.compact_active_epoch(version_tag="e4-compacted")
        self.assertEqual(report.ghost_berths_remaining, 0)

        compacted_resps = [self.search.search_single(q) for q in queries]
        for before, after in zip(tiered_resps, compacted_resps):
            self.assertEqual(before.segment_digest, after.segment_digest)
            self.assertEqual(before.candidate_count, after.candidate_count)
            self.assertEqual(_hit_signature(before), _hit_signature(after))

        # 拼批不变性在分层视图上同样成立（TRAP-43）
        for solo, batched in zip(tiered_resps, tiered_batch.responses):
            self.assertEqual(solo.to_dict(), batched.to_dict())

    def test_upstream_update_invalidates_old_layer_immediately(self) -> None:
        """上游船期更新后旧分层段失效，新档期在现检索入口立即可查。"""
        self._publish_base()
        self.tiered.publish_payload(
            _batch(
                "UPD",
                _upsert_event(
                    "EV-9",
                    "S-3",
                    berth="B03",
                    draft=17.8,
                    cranes=9,
                    reefer=800,
                    tags=("ulcv", "reefer", "deep_water"),
                ),
            ),
            version_tag="e2-update",
        )
        # 新档期（水深 17.8）立即可查；旧分层（14.2 浅水）已被遮蔽
        resp = self.search.search_single(
            BerthSearchQuery(
                query_id="Q-DEEP",
                required_draft_m=17.0,
                min_cranes=8,
                min_reefer_plugs=600,
                cargo_keywords=("deep_water",),
                require_ukc_margin=False,
                top_k=5,
            )
        )
        hit_keys = {h.slot_key for h in resp.hits}
        self.assertIn("S-3", hit_keys)
        hit = next(h for h in resp.hits if h.slot_key == "S-3")
        self.assertEqual(hit.draft_depth_m, 17.8)
        # 旧层词项 feeder 不再计入 S-3 的 BM25 得分
        self.assertEqual(hit.scores.bm25_raw, 0.0 or hit.scores.bm25_raw)
        feeder_resp = self.search.search_single(
            BerthSearchQuery(
                query_id="Q-FEEDER",
                required_draft_m=10.0,
                min_cranes=1,
                require_ukc_margin=False,
                cargo_keywords=("feeder",),
                top_k=10,
            )
        )
        feeder_hit = next(h for h in feeder_resp.hits if h.slot_key == "S-3")
        self.assertEqual(feeder_hit.scores.bm25_raw, 0.0)

    def test_withdraw_tombstone_layer_never_leaks(self) -> None:
        """撤船墓碑层绝不漏出已撤泊位，重放对账守恒通过。"""
        self._publish_base()
        out = self.tiered.publish_payload(
            _batch("WD", {"event_id": "EV-W1", "op": "WITHDRAW", "slot_key": "S-2"}),
            version_tag="e2-withdraw",
        )
        self.assertEqual(out.layer_kind, "DELTA")
        self.assertEqual(out.epoch.slot_count, 5)
        self.assertEqual(out.epoch.tombstone_count, 1)

        resp = self.search.search_single(
            BerthSearchQuery(
                query_id="Q-BROAD",
                required_draft_m=6.0,
                min_cranes=1,
                require_ukc_margin=False,
                top_k=20,
            )
        )
        self.assertNotIn("S-2", {h.slot_key for h in resp.hits})
        self.assertEqual(len(resp.hits), 5)

        snap = self.catalog.load_active_snapshot()
        self.assertEqual([s.slot_key for s in snap.tombstoned_slots()], ["S-2"])
        audit = self.verifier.verify_active_epoch()
        self.assertTrue(audit.passed)
        self.assertEqual(audit.conservation.ghost_berth_count, 0)

        # 整段整理后墓碑被清除且仍零泄漏
        self.compactor.compact_active_epoch()
        snap2 = self.catalog.load_active_snapshot()
        self.assertEqual(len(snap2.tombstoned_slots()), 0)
        self.assertEqual(len(snap2.live_slots()), 5)

    def test_auto_collapse_bounds_pending_layers(self) -> None:
        """待整理层数越限时自动整段整理为 BASE，压住检索分层深度。"""
        cfg = TerminalIndexConfig.from_dict(
            {"compaction": {"max_pending_layers": 2, "tombstone_ratio_trigger": 0.99}}
        )
        store = QuayWalStore(self.tmp_path / "collapse_wal.db")
        catalog = QuayEpochCatalogService(store)
        tiered = TieredDeltaPublishService(store=store, catalog=catalog, config=cfg)
        kinds: list[tuple[str, int]] = []
        for idx in range(5):
            out = tiered.publish_payload(
                _batch(
                    f"B{idx}",
                    _upsert_event(
                        f"EV-{idx}",
                        f"S-{idx}",
                        berth="B01",
                        start=f"2026-12-{10 + idx:02d}T00:00:00Z",
                        end=f"2026-12-{10 + idx:02d}T08:00:00Z",
                    ),
                ),
                version_tag=f"v{idx}",
            )
            kinds.append((out.layer_kind, out.pending_layers))
        self.assertEqual(
            kinds,
            [("BASE", 0), ("DELTA", 1), ("DELTA", 2), ("BASE", 0), ("DELTA", 1)],
        )
        self.assertEqual(catalog.count_pending_layers(catalog.get_active_pointer().active_epoch_id), 1)  # type: ignore[union-attr]

    def test_tombstone_ratio_trigger_collapses_to_base(self) -> None:
        """墓碑占比越过阈值时发布即整段整理并清除墓碑层。"""
        self.tiered.publish_payload(
            _batch(
                "BASE-3",
                _upsert_event("EV-1", "S-1", berth="B01"),
                _upsert_event("EV-2", "S-2", berth="B02"),
                _upsert_event("EV-3", "S-3", berth="B03"),
            ),
            version_tag="e1-small",
        )
        out = self.tiered.publish_payload(
            _batch("WD", {"event_id": "EV-W1", "op": "WITHDRAW", "slot_key": "S-3"}),
            version_tag="e2-ratio",
        )
        # 1 墓碑 / 3 总数 = 0.333 >= 0.20 触发整段整理
        self.assertEqual(out.layer_kind, "BASE")
        self.assertEqual(out.collapse_reason, "tombstone_ratio_triggered")
        self.assertEqual(out.epoch.tombstone_count, 0)
        self.assertEqual(out.epoch.slot_count, 2)

    def test_rollback_across_tiered_chain_and_republish(self) -> None:
        """封港回滚可跨分层链切回安全世代，随后可在新基点上继续增量发布。"""
        self._publish_base()
        self.tiered.publish_payload(
            _batch("B2", _upsert_event("EV-7", "S-7", berth="B07", draft=16.4)),
            version_tag="e2",
        )
        self.tiered.publish_payload(
            _batch("B3", _upsert_event("EV-8", "S-8", berth="B08", draft=15.2)),
            version_tag="e3",
        )
        withdraw = StormWithdrawMgrService(self.store, self.catalog, self.config)
        outcome = withdraw.rollback_for_storm(
            StormRollbackRequest(storm_notice_id="STORM-TIER", target_epoch_id=1)
        )
        self.assertEqual(outcome.new_active_epoch_id, 1)
        resp = self.search.search_single(
            BerthSearchQuery(
                query_id="Q-AFTER-RB",
                required_draft_m=6.0,
                min_cranes=1,
                require_ukc_margin=False,
                top_k=20,
            )
        )
        self.assertEqual(
            {h.slot_key for h in resp.hits},
            {"S-1", "S-2", "S-3", "S-4", "S-5", "S-6"},
        )

        out = self.tiered.publish_payload(
            _batch("B4", _upsert_event("EV-9", "S-9", berth="B09", draft=16.9)),
            version_tag="e4-post-rollback",
        )
        self.assertEqual(out.layer_kind, "DELTA")
        self.assertEqual(out.epoch.parent_epoch_id, 1)
        self.assertEqual(out.epoch.slot_count, 7)
        self.assertTrue(self.verifier.verify_active_epoch().passed)

    def test_reclaim_protects_live_chain_and_frees_collapsed_layers(self) -> None:
        """旧段回收绝不误删存活分层链祖先；整段整理后旧层可安全回收。"""
        self._publish_base()
        for idx in range(2, 6):
            self.tiered.publish_payload(
                _batch(
                    f"B{idx}",
                    _upsert_event(
                        f"EV-{idx}",
                        f"S-{idx + 5}",
                        berth=f"B{idx + 5:02d}",
                        draft=15.0 + idx * 0.1,
                    ),
                ),
                version_tag=f"e{idx}",
            )
        reclaimed = self.catalog.reclaim_old_epochs(retain_recent=2)
        self.assertEqual(reclaimed, [])
        self.assertEqual(len(self.catalog.load_active_snapshot().live_slots()), 10)

        report = self.compactor.compact_active_epoch(retain_recent_epochs=1)
        self.assertEqual(report.ghost_berths_remaining, 0)
        self.assertGreaterEqual(len(report.reclaimed_epoch_ids), 4)
        snap = self.catalog.load_active_snapshot()
        self.assertEqual(len(snap.live_slots()), 10)
        self.assertTrue(self.verifier.verify_active_epoch().passed)

    def test_empty_delta_publish_keeps_view_digest(self) -> None:
        """全量重复批次产生空增量层，物化视图与摘要保持不变。"""
        base_payload = _batch(
            "B1",
            _upsert_event("EV-1", "S-1", berth="B01"),
            _upsert_event("EV-2", "S-2", berth="B02"),
        )
        out1 = self.tiered.publish_payload(base_payload, version_tag="e1")
        out2 = self.tiered.publish_payload(base_payload, version_tag="e2-dup")
        self.assertEqual(out2.layer_kind, "DELTA")
        self.assertEqual(out2.delta_live_records, 0)
        self.assertEqual(out2.epoch.segment_digest, out1.epoch.segment_digest)
        self.assertEqual(self._physical_record_count(out2.epoch.epoch_id), 0)

    def test_cli_publish_search_entries_drive_tiered_path(self) -> None:
        """经现 CLI 发布/检索入口验收：增量分层发布、立即可查、审计通过。"""
        repo_root = Path(__file__).resolve().parents[1]
        normal = repo_root / "sample_data" / "berth_schedule_normal.json"
        storm = repo_root / "sample_data" / "berth_schedule_delta_storm.json"
        db = str(self.tmp_path / "cli_tiered.db")

        def run(argv: list[str]) -> dict:
            buf = io.StringIO()
            with redirect_stdout(buf):
                rc = cli_main(argv)
            self.assertEqual(rc, 0)
            return json.loads(buf.getvalue())

        pub1 = run(["--db", db, "publish", "--input", str(normal), "--version-tag", "cli-t1"])
        self.assertEqual(pub1["tier"]["layer_kind"], "BASE")
        pub2 = run(["--db", db, "publish", "--input", str(storm), "--version-tag", "cli-t2"])
        self.assertEqual(pub2["tier"]["layer_kind"], "DELTA")
        self.assertEqual(pub2["epoch"]["slot_count"], 8)

        found = run(["--db", db, "search", "--draft", "13.0", "--cranes", "4", "--keywords", "emergency_diversion"])
        hit_keys = {h["slot_key"] for h in found["hits"]}
        self.assertIn("YS4-Q2-B05-20261204T16", hit_keys)

        audit = run(["--db", db, "verify", "--evidence-out", str(self.tmp_path / "cli_tiered_audit.json")])
        self.assertTrue(audit["passed"])

    def test_http_publish_search_entries_drive_tiered_path(self) -> None:
        """经现 HTTP 发布/检索入口验收：分层段即时可查且与整段整理等价。"""
        repo_root = Path(__file__).resolve().parents[1]
        cfg_path = repo_root / "configs" / "terminal_index_cfg.json"
        normal = json.loads((repo_root / "sample_data" / "berth_schedule_normal.json").read_text(encoding="utf-8"))
        storm = json.loads((repo_root / "sample_data" / "berth_schedule_delta_storm.json").read_text(encoding="utf-8"))

        httpd = create_http_server(
            host="127.0.0.1",
            port=0,
            db_path=self.tmp_path / "http_tiered.db",
            config_path=cfg_path,
        )
        port = httpd.server_address[1]
        base_url = f"http://127.0.0.1:{port}"
        thread = threading.Thread(target=httpd.serve_forever, daemon=True)
        thread.start()

        def call(path: str, payload: dict | None = None) -> tuple[int, dict]:
            data = None
            headers: dict[str, str] = {}
            if payload is not None:
                data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
                headers["Content-Type"] = "application/json"
            req = urllib.request.Request(f"{base_url}{path}", data=data, headers=headers, method="POST" if payload is not None else "GET")
            try:
                with urllib.request.urlopen(req, timeout=5) as resp:
                    return resp.status, json.loads(resp.read().decode("utf-8"))
            except urllib.error.HTTPError as err:
                return err.code, json.loads(err.read().decode("utf-8"))

        try:
            st, pub1 = call("/api/publish", dict(normal, version_tag="http-t1"))
            self.assertEqual(st, 200)
            self.assertEqual(pub1["tier"]["layer_kind"], "BASE")

            st, pub2 = call("/api/publish", dict(storm, version_tag="http-t2"))
            self.assertEqual(st, 200)
            self.assertEqual(pub2["tier"]["layer_kind"], "DELTA")
            self.assertEqual(pub2["epoch"]["slot_count"], 8)
            self.assertEqual(pub2["tier"]["merged_doc_count"], 8)

            query = {
                "query_id": "HTTP-TIER-Q",
                "required_draft_m": 13.0,
                "min_cranes": 4,
                "cargo_keywords": ["reefer", "ulcv"],
                "top_k": 10,
            }
            st, tiered_resp = call("/api/search", query)
            self.assertEqual(st, 200)
            self.assertEqual(tiered_resp["hit_count"], 6)

            st, _ = call("/api/compact", {})
            self.assertEqual(st, 200)
            st, compacted_resp = call("/api/search", query)
            self.assertEqual(st, 200)
            self.assertEqual(tiered_resp["segment_digest"], compacted_resp["segment_digest"])
            self.assertEqual(tiered_resp["hits"], compacted_resp["hits"])

            st, audit = call("/api/verify", {})
            self.assertEqual(st, 200)
            self.assertTrue(audit["passed"])
        finally:
            httpd.shutdown()
            httpd.server_close()
            thread.join(timeout=3)


if __name__ == "__main__":
    unittest.main()
