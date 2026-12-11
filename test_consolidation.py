import hashlib
import json
import sqlite3
import unittest
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import Mock, patch

import 记忆分流 as routing
from ring_hub_store import (
    DB_NAME, MIGRATION_COLUMNS, claim_dispatch, create_dispatch, database, initialize,
    list_dispatches, save_recording, update_dispatch_status,
)
from test_dispatch_routing import transcript_text, Stream


def grade(identifier, **updates):
    return {"slice_id": identifier, "owner": "self", "actionable": True, "core_task": True, "urgent": True,
            "decided_now": False, "disposition": "current", "importance": "高", "importance_reason": "主线任务本周交付",
            "skip_reason": "", **updates}


def task(ids, **updates):
    return {"slice_id": ids[-1], "slice_ids": ids, "task_title": "整理设备校准方案", "target_ai": "Codex",
            "task_prompt": "编写校准检查清单。", "delivery_mode": "直接交付成品", "use_web_search": False, **updates}


class ConsolidationTest(unittest.TestCase):
    def setUp(self):
        temporary = TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.path = self.root / DB_NAME
        (self.root / "API配置.txt").write_text("API_KEY=sample-key\nAUTO_DISPATCH=false\n")
        (self.root / "本地隐私拦截词.txt").write_text("私密词\n")
        routing.save_task_list(self.root, ["任务1：校准检查", "私密词的事项"])
        self.transcript = self.root / "transcript.md"
        self.transcript.write_text(transcript_text(["设备背景。", "请今天编写校准清单。", "旧方案取消。", "小王负责本周合同。"] ))
        self.slices = [routing.slice_entry("recording", f"s{i}", "valuable", "校准方案", "准备校准清单。", "校准方案内容。",
                                           "#校准", "中", f"00:00:0{i*2}.000", f"00:00:0{i*2+2}.000", "demo.wav", [])
                       for i in range(4)]
        self.ids = [item["id"] for item in self.slices]
        self.candidates = [{"slice_id": identifier, "category": "高价值待建档"} for identifier in self.ids]
        initialize(self.path)

    def validate(self, grades, tasks, allow=True):
        return routing.validate_consolidation(json.dumps({"slice_grades": grades, "merged_dispatches": tasks}, ensure_ascii=False),
                                               self.candidates, ["私密词"], allow)

    def test_other_urgent_superseded_and_cross_time_merge(self):
        a, b, old, other = self.ids
        output = self.validate([grade(a), grade(b), grade(old, disposition="superseded"), grade(other, owner="other")],
                               [task([a, b]), task([old]), task([other])])
        grades = {g["slice_id"]: g for g in output["slice_grades"]}
        self.assertEqual(grades[other]["importance"], "低")
        self.assertEqual(grades[other]["importance_reason"], "他人事项·仅留档知悉")
        self.assertEqual(grades[other]["skip_reason"], "他人事项·仅归档")
        self.assertEqual(grades[old]["importance"], "低")
        self.assertEqual(grades[old]["skip_reason"], "已由后文更新·不重复派单")
        self.assertEqual(grades[a]["importance"], grades[b]["importance"])
        self.assertEqual(len(output["merged_dispatches"]), 1)
        for item in self.slices:
            item.update({key: grades[item["id"]][key] for key in ("importance", "importance_reason", "skip_reason")})
        recording = dict(id="recording", filename="demo.wav", recorded_at="2026-12-08", duration_sec=8,
                         summary="校准检查", full_transcript="原始测试逐字稿")
        plan = {"recording": recording, "slices": self.slices, "merged_dispatches": output["merged_dispatches"]}
        pending = routing.pending_dispatches(self.root, self.transcript, plan)
        self.assertTrue(save_recording(self.path, recording, self.slices, dispatches=pending))
        self.assertFalse(save_recording(self.path, recording, self.slices, dispatches=pending))
        row, = list_dispatches(self.path)
        self.assertEqual(row["slice_id"], b)
        self.assertEqual(json.loads(row["slice_ids_json"]), [a, b])
        self.assertEqual(row["task_title"], "整理设备校准方案")
        # A new local privacy rule rejects the whole joint order instead of dropping a member.
        self.slices[0]["content"] = "私密词"
        self.assertEqual(routing.pending_dispatches(self.root, self.transcript, plan), {})
        fresh = self.root / "privacy-check.db"
        initialize(fresh)
        with self.assertRaises(ValueError):
            save_recording(fresh, recording, self.slices, dispatches={b: output["merged_dispatches"][0]})
        with database(fresh, readonly=True) as db:
            self.assertEqual(db.execute("SELECT count(*) FROM recordings").fetchone()[0], 0)

    def test_delivery_search_and_invalid_response(self):
        a, b, c, d = self.ids
        grades = [grade(a, urgent=False), grade(b, disposition="deferred"), grade(c, owner="unknown"), grade(d, actionable=False)]
        output = self.validate(grades, [task([a], delivery_mode="复杂任务·先出拆解草案", use_web_search=True)], allow=False)
        self.assertEqual(output["slice_grades"][0]["importance"], "中")
        self.assertEqual([g["importance"] for g in output["slice_grades"]][1:], ["低"] * 3)
        dispatch, = output["merged_dispatches"]
        self.assertFalse(dispatch["use_web_search"])
        self.assertIn("一页结构化的可行方案对比", dispatch["task_prompt"])
        for bad in ([task([a], task_prompt="整理私密词")], [task([a, "absent"])], [task([a]), task([a])]):
            output = self.validate(grades, bad)
            self.assertLessEqual(len(output["merged_dispatches"]), 1)
            self.assertNotIn("私密词", json.dumps(output["merged_dispatches"], ensure_ascii=False))
        self.assertEqual(len(self.validate([grade(a)], [])["slice_grades"]), 4)

    def test_long_importance_reason_is_trimmed_and_privacy_checked_before_truncation(self):
        reason = "佩戴者明确负责核心设计并且需要本周五之前提交验证方案"
        grades = [grade(identifier, importance_reason="  " + reason + "  ") for identifier in self.ids]
        result = self.validate(grades, [task(self.ids[:2])])
        self.assertTrue(all(item["importance_reason"] == reason[:14] for item in result["slice_grades"]))
        for invalid in (" ", None, reason + "私密词"):
            result = self.validate([grade(identifier, importance_reason=invalid) for identifier in self.ids], [])
            self.assertTrue(all(len(item["importance_reason"]) <= 14 for item in result["slice_grades"]))
            if isinstance(invalid, str) and "私密词" in invalid:
                self.assertTrue(all(item["importance"] == "低" for item in result["slice_grades"]))

    def test_consolidation_retry_uses_global_json_instructions(self):
        content = json.dumps({"slice_grades": [grade(identifier) for identifier in self.ids], "merged_dispatches": []})
        client = Mock()
        client.chat.completions.create.side_effect = [
            Stream(text)
            for text in ("{}", content)
        ]
        def validate(text):
            return routing.validate_consolidation(text, self.candidates, ["私密词"], True)
        result = routing.ask_cloud(client, "bailian", "qwen-plus", "{}", [], {},
                                   system_prompt=routing.CONSOLIDATION_PROMPT, validator=validate)
        self.assertEqual(len(result["slice_grades"]), len(self.ids))
        retry = client.chat.completions.create.call_args_list[1].kwargs["messages"][0]["content"]
        self.assertIn("修复上次 JSON", retry)
        self.assertIn("slice_grades", retry)
        self.assertNotIn("每个 id 必须按顺序恰好覆盖一次", retry)

    def test_cloud_timeout_is_180_seconds(self):
        with routing.open_client("sample-key", "https://example.test/v1") as client:
            self.assertEqual(client.timeout.connect, 20)
            self.assertEqual(client.timeout.read, 180)

    def test_safe_context_config_preservation_and_cache(self):
        routing.save_dispatch_config(self.root, AUTO_DISPATCH=False, WEBHOOK_URL="https://example.test")
        routing.save_user_perspective_config(self.root, user_identity="称呼私密词", allow_web_search=False)
        routing.save_dispatch_config(self.root, AUTO_DISPATCH=True)
        self.assertEqual(routing.dispatch_config(self.root), (True, "https://example.test"))
        context = routing.safe_user_context(self.root, ["私密词"])
        self.assertEqual(context["user_identity"], "称呼[佩戴者]")
        self.assertNotIn("私密词", json.dumps(context, ensure_ascii=False))
        self.assertFalse(routing.user_perspective_config(self.root)["allow_web_search"])
        self.assertIn("私密词的事项", routing.read_task_list(self.root))
        calls = []
        def fake_ask(client, provider, model, payload, safe_ids=None, tasks=None, **options):
            calls.append(json.loads(payload))
            ids = [item["slice_id"] for item in calls[-1]["slices"]]
            return options["validator"](json.dumps({"slice_grades": [grade(i) for i in ids], "merged_dispatches": [task(ids)]}))
        progress = {"consolidation": {"digest": "old", "result": {}}}
        with patch.object(routing, "open_client"), patch.object(routing, "ask_cloud", side_effect=fake_ask):
            results = [routing.consolidate_recording_plan(self.root, self.slices, {}, "sample-key", "bailian", "", progress,
                                                         lambda: None, words=["私密词"]) for _ in range(2)]
        self.assertEqual(results[0], results[1])
        self.assertEqual(len(calls), 1)
        self.assertNotIn("私密词", json.dumps(calls, ensure_ascii=False))

    def test_priority_manual_then_importance_then_fifo_and_cancel(self):
        save_recording(self.path, dict(id="recording", filename="demo.wav", recorded_at="2026-12-08", duration_sec=8,
                                      summary="校准", full_transcript="测试"), self.slices)
        with database(self.path) as db, db:
            db.execute("UPDATE slices SET importance='高' WHERE id=?", (self.ids[1],))
        normal = create_dispatch(self.path, self.ids[0], "Codex", "自动分派")
        high = create_dispatch(self.path, self.ids[1], "Codex", "自动分派")
        high2 = create_dispatch(self.path, self.ids[1], "Codex", "自动分派")
        manual = create_dispatch(self.path, self.ids[0], "Codex", "手动派发")
        self.assertEqual(claim_dispatch(self.path, False)["id"], manual)
        self.assertIsNone(claim_dispatch(self.path, False))
        self.assertEqual([claim_dispatch(self.path, True)["id"] for _ in range(3)], [high, high2, normal])
        update_dispatch_status(self.path, manual, "已取消")
        row = next(row for row in list_dispatches(self.path) if row["id"] == manual)
        self.assertEqual((row["status"], row["result_summary"]), ("失败", "已由用户手动停止。"))

    def test_existing_project_database_copy_migrates_without_data_changes(self):
        source = Path(__file__).resolve().with_name(DB_NAME)
        if not source.exists():
            source = self.path
        digest = hashlib.sha256(source.read_bytes()).digest()
        path = self.root / "legacy.db"
        with database(source, readonly=True) as old, closing(sqlite3.connect(path)) as new:
            old.backup(new)
        # Reproduce the pre-upgrade column layout even after the user's real database has migrated.
        with database(path) as db, db:
            for table, fields in MIGRATION_COLUMNS.items():
                existing = {row["name"] for row in db.execute(f"PRAGMA table_info({table})")}
                for field in fields:
                    if field in existing:
                        db.execute(f"ALTER TABLE {table} DROP COLUMN {field}")
        tables = ("recordings", "slices", "usage_ledger", "slice_dispatches")
        with database(path, readonly=True) as db:
            columns = {table: [row["name"] for row in db.execute(f"PRAGMA table_info({table})")] for table in tables}
            rows = {table: [tuple(row) for row in db.execute(f"SELECT * FROM {table} ORDER BY id")] for table in tables}
            indexes = list(db.execute("SELECT name,sql FROM sqlite_master WHERE type='index'"))
        initialize(path)
        initialize(path)
        with database(path, readonly=True) as db:
            for table in tables:
                self.assertEqual([tuple(row) for row in db.execute(f"SELECT {','.join(columns[table])} FROM {table} ORDER BY id")], rows[table])
            for table, fields in MIGRATION_COLUMNS.items():
                self.assertTrue(set(fields) <= {row["name"] for row in db.execute(f"PRAGMA table_info({table})")})
            upgraded_indexes = set(map(tuple, db.execute("SELECT name,sql FROM sqlite_master WHERE type='index'")))
            self.assertTrue(set(map(tuple, indexes)) <= upgraded_indexes)
            self.assertEqual(db.execute("PRAGMA foreign_key_check").fetchall(), [])
        self.assertEqual(hashlib.sha256(source.read_bytes()).digest(), digest)


if __name__ == "__main__":
    unittest.main()
