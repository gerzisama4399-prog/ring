import hashlib
import io
import json
import sqlite3
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import patch

import 记忆分流 as routing
import 语音记忆底座 as watcher
from ring_hub_store import DB_NAME, database, initialize, list_dispatches, save_recording


def start_time(index):
    return f"00:00:{index * 2:02d}.000"


def transcript_text(paragraphs):
    return (
        "# 录音逐字稿\n\n- 记录时间（转写开始）：2026-12-04 09:00:00\n"
        "- 原音频文件名：demo.wav\n\n## 中文逐字稿\n\n"
        + "\n\n".join(f"**[{start_time(i)} – {start_time(i + 1)}]**\n\n{text}"
                      for i, text in enumerate(paragraphs))
    )


class ConfigTest(unittest.TestCase):
    def test_defaults_legacy_values_and_json_precedence(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            self.assertEqual(routing.dispatch_config(root), (True, ""))
            config = root / "API配置.txt"
            config.write_text("API_KEY=sample-key\nAPI_PROVIDER=DeepSeek\nMODEL_NAME=deepseek-chat\n")
            self.assertEqual(routing.api_config(root), ("sample-key", "deepseek", "deepseek-chat"))
            self.assertIsNone(routing.validate_api_config(*routing.api_config(root)))
            self.assertEqual(routing.dispatch_config(root), (True, ""))
            with config.open("a") as file:
                file.write("AUTO_DISPATCH=FALSE\nWEBHOOK_URL=https://example.test/hook\n")
            self.assertEqual(routing.dispatch_config(root), (False, "https://example.test/hook"))
            override = root / ".底座数据" / "分发配置.json"
            override.parent.mkdir()
            override.write_text('{"AUTO_DISPATCH": true}')
            self.assertEqual(routing.dispatch_config(root), (True, "https://example.test/hook"))
            override.write_text('{"AUTO_DISPATCH": false, "WEBHOOK_URL": ""}')
            self.assertEqual(routing.dispatch_config(root), (False, ""))
            self.assertEqual(routing.api_config(root), ("sample-key", "deepseek", "deepseek-chat"))

    def test_invalid_settings_do_not_silently_enable_dispatch(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "API配置.txt").write_text("AUTO_DISPATCH=maybe\n")
            with self.assertRaisesRegex(routing.ProcessingError, "AUTO_DISPATCH"):
                routing.dispatch_config(root)
            override = root / ".底座数据" / "分发配置.json"
            override.parent.mkdir()
            for value in ('{"AUTO_DISPATCH": "false"}', '{"AUTO_DISPATCH": false, "WEBHOOK_URL": 42}', '[]', '{'):
                with self.subTest(value=value):
                    override.write_text(value)
                    with self.assertRaises(routing.ProcessingError):
                        routing.dispatch_config(root)


class Stream:
    def __init__(self, text):
        self.text = text
    def __enter__(self):
        return self
    def __exit__(self, *args):
        return False
    def __iter__(self):
        for index in range(0, len(self.text), 37):
            yield SimpleNamespace(choices=[SimpleNamespace(delta=SimpleNamespace(content=self.text[index:index+37]), finish_reason=None)])
        yield SimpleNamespace(choices=[SimpleNamespace(delta=SimpleNamespace(content=None), finish_reason="stop")])


class ChapterTest(unittest.TestCase):
    def test_source_blocks_windows_and_private_barriers(self):
        paragraphs = [routing.Paragraph(f"{start_time(i)} – {start_time(i+1)}", "语义片段。" * 8) for i in range(20)]
        units = routing.make_units(paragraphs, {7})
        self.assertEqual([item['id'] for item in units], list(range(1,len(units)+1)))
        self.assertTrue(all(len(item['text'])<=240 for item in units))
        self.assertEqual(sum(item['blocked'] for item in units), 1)
        self.assertEqual(sum(len(item['text'].replace('\n','')) for item in units if not item['blocked']),
                         sum(len(p.text) for i,p in enumerate(paragraphs) if i!=7))
        many = [{**units[0], 'id':i+1,'text':'文'*240} for i in range(100)]
        self.assertEqual([len(batch) for batch in routing.batches(many)], [50,50])

    def test_chapter_ranges_self_heal_without_losing_source(self):
        units = [dict(id=i,text=f'原文{i}',blocked=i==4,start_time=start_time(i),end_time=start_time(i+1)) for i in range(1,9)]
        response = {'chapters':[
            {'start_id':6,'end_id':999,'category':'matched','matches':[{'task_id':'invalid'}],'title':'题'*100},
            {'start_id':-3,'end_id':2,'category':'valuable'},
            {'start_id':2,'end_id':3,'category':'valuable'},
            {'start_id':'bad','end_id':5},
        ]}
        chapters = routing.normalize_chapters(json.dumps(response),units,{},[])
        self.assertEqual([i for chapter in chapters for i in chapter['ids']], [1,2,3,5,6,7,8])
        self.assertEqual(chapters[-1]['category'],'valuable')
        self.assertEqual(len(chapters[-1]['title']),60)
        self.assertEqual(next(c for c in chapters if c['ids']==[5])['category'],'chitchat')

    def test_returned_private_text_is_isolated_before_truncation(self):
        units=[dict(id=1,text='原始安全文字',blocked=False,start_time=start_time(0),end_time=start_time(1))]
        chapter,=routing.normalize_chapters(json.dumps({'chapters':[{'start_id':1,'end_id':1,'title':'文'*100+'保险凭证'}]}), units, {}, ['保险凭证'])
        self.assertEqual(chapter['category'],'private')
        self.assertNotIn('保险凭证',json.dumps(chapter,ensure_ascii=False))

    def test_streaming_window_cache_and_progress(self):
        units=[dict(id=1,text='请编写校准清单。',blocked=False,start_time=start_time(0),end_time=start_time(1))]
        progress={'cloud_batches':{'old':'obsolete'}}
        messages=[]
        with patch.object(routing,'open_client') as opened:
            create=opened.return_value.__enter__.return_value.chat.completions.create
            create.side_effect=lambda **kwargs: Stream(json.dumps({'chapters':[{'start_id':1,'end_id':1,'category':'valuable','title':'校准清单'}]}))
            for _ in range(2):
                result=routing.cloud_segments(units,{},'sample-key','bailian','',progress,lambda:None,notify=messages.append)
                self.assertEqual(result[0]['ids'],[1])
            create.assert_called_once()
            self.assertTrue(create.call_args.kwargs['stream'])
        self.assertIn('正在划分话题章节（1/1）…',messages)


class SaveTest(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.path = self.root / DB_NAME
        self.privacy = self.root / "本地隐私拦截词.txt"
        self.privacy.write_text("保险凭证\n", encoding="utf-8")
        (self.root / "API配置.txt").write_text("API_KEY=sample-key\nAUTO_DISPATCH=false\n", encoding="utf-8")
        initialize(self.path)

    def recording(self):
        return dict(id="recording", filename="demo.wav", recorded_at="2026-12-04 09:00", duration_sec=2,
                    summary="校准", full_transcript="请编写校准清单。")

    def slice(self, code, category="valuable", **dispatch):
        return routing.slice_entry("recording", code, category, "校准清单", "需要清单。", "请编写校准清单。",
                                   "#校准", "中", start_time(0), start_time(1), "demo.wav", [], **dispatch)

    def test_existing_database_and_legacy_plan(self):
        with database(self.path) as db, db:
            db.execute("DROP TABLE slice_dispatches")
        recording, slices = self.recording(), [self.slice("old")]
        # Receipt shape predates dispatch metadata and does not require access to an original transcript.
        self.assertEqual(routing.pending_dispatches(self.root, self.root / "absent.md", {"slices": slices}), {})
        self.assertTrue(save_recording(self.path, recording, slices))
        initialize(self.path)
        self.assertFalse(save_recording(self.path, recording, slices))
        self.assertEqual(list_dispatches(self.path), [])
        with database(self.path, readonly=True) as db:
            self.assertEqual(dict(db.execute("SELECT * FROM recordings").fetchone()), recording)
            self.assertEqual(dict(db.execute("SELECT * FROM slices").fetchone()), slices[0])

    def test_recording_dispatches_are_atomic_and_replay_safe(self):
        safe = self.slice("safe")
        private = self.slice("private", "private")
        unshared = {**self.slice("local"), "in_mcp": 0}
        dispatches = {item["id"]: ("Codex", "编写校准清单。") for item in (safe, private, unshared)}
        with database(self.path) as db, db:
            db.execute("""
                CREATE TRIGGER fail_dispatch BEFORE INSERT ON slice_dispatches
                BEGIN SELECT RAISE(ABORT, 'test dispatch insert failure'); END
            """)
        with self.assertRaises(sqlite3.IntegrityError):
            save_recording(self.path, self.recording(), [safe, private, unshared], dispatches=dispatches)
        with database(self.path) as db, db:
            self.assertEqual(db.execute("SELECT count(*) FROM recordings").fetchone()[0], 0)
            self.assertEqual(db.execute("SELECT count(*) FROM slices").fetchone()[0], 0)
            db.execute("DROP TRIGGER fail_dispatch")
        self.assertTrue(save_recording(self.path, self.recording(), iter([safe, private, unshared]), dispatches=dispatches))
        self.assertFalse(save_recording(self.path, self.recording(), [safe, private, unshared], dispatches=dispatches))
        entry, = list_dispatches(self.path)
        self.assertEqual((entry["slice_id"], entry["trigger_mode"], entry["status"]), (safe["id"], "自动分派", "待派发"))

    def test_saved_plan_rechecks_latest_rules_against_original_and_prompt(self):
        transcript = self.root / "original.md"
        transcript.write_text(transcript_text(["来源型号甲，请编写校准清单。", "请安排日程。", "请制作测试模板。"]), encoding="utf-8")
        source = self.slice("source", dispatch_target="Codex", dispatch_prompt="编写校准清单。")
        prompt = {**self.slice("prompt", dispatch_target="Webhook助理", dispatch_prompt="安排型号乙的日程。"),
                  "start_time": start_time(1), "end_time": start_time(2)}
        safe = {**self.slice("safe", dispatch_target="Codex", dispatch_prompt="制作测试模板。"),
                "start_time": start_time(2), "end_time": start_time(3)}
        plan = {"recording": self.recording(), "slices": [source, prompt, safe]}
        self.assertEqual(len(routing.pending_dispatches(self.root, transcript, plan)), 3)
        self.privacy.write_text("型号甲\n型号乙\n", encoding="utf-8")
        self.assertEqual(routing.pending_dispatches(self.root, transcript, plan), {safe["id"]: ("Codex", "制作测试模板。")})

    def test_recording_pipeline_routes_public_tasks_only(self):
        archive, memory, data = [self.root / name for name in ("archive", "memory", ".底座数据")]
        for directory in (archive, data, memory / routing.RAW_DIRECTORY, *[memory / d for d in routing.DIRECTORIES.values()]):
            directory.mkdir(parents=True, exist_ok=True)
        (self.root / "我的任务清单.txt").write_text("任务 1：设备校准\n", encoding="utf-8")
        (self.root / "API配置.txt").write_text("API_KEY=sample-key\nAUTO_DISPATCH=true\n", encoding="utf-8")
        original = transcript_text([
            "请编写校准清单。", "请添加校准日程。", "设备已经就位。", "今天风很大。", "这段需要隔离。",
            "请查找保险凭证。", "请生成整理模板。", "请制作测试模板。",
        ]).encode()
        source = self.root / "demo.wav"
        source.write_bytes(b"test audio")
        queued_at_wake = []
        with (patch.multiple(watcher, ROOT=self.root, ARCHIVE=archive, MEMORY=memory, DATA=data),
              patch.object(watcher, "transcribe", return_value=(original, None, 16)),
              patch.object(watcher, "wake_dispatcher", side_effect=lambda root: queued_at_wake.extend(list_dispatches(root / DB_NAME))),
              patch.object(routing, "open_client") as open_client, redirect_stdout(io.StringIO())):
            create = open_client.return_value.__enter__.return_value.chat.completions.create
            def cloud_reply(**request):
                from test_consolidation import grade, task
                payload = json.loads(request["messages"][1]["content"])
                if request["messages"][0]["content"].startswith(routing.CONSOLIDATION_PROMPT):
                    ids = [item["slice_id"] for item in payload["slices"]]
                    content = {"slice_grades": [grade(id_) for id_ in ids], "merged_dispatches": [task(ids)]}
                else:
                    ids = [item["id"] for item in payload["paragraphs"] if not item["blocked"]]
                    content = {"chapters":[{"start_id":min(ids),"end_id":max(ids),"category":"valuable","title":"校准计划","actions":["编写清单"]}]}
                return Stream(json.dumps(content))
            create.side_effect = cloud_reply
            watcher.process_recording(None, source, watcher.file_signature(source))
            self.assertEqual(create.call_count, 2)
            sent = create.call_args_list[0].kwargs["messages"][1]["content"]
            self.assertNotIn("保险凭证", sent)
            self.assertNotIn("请查找保险凭证", sent)

        rows = list_dispatches(self.path)
        self.assertEqual(queued_at_wake, rows)
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["target_ai"], "Codex")
        self.assertGreaterEqual(len(json.loads(rows[0]["slice_ids_json"])), 2)
        with database(self.path, readonly=True) as db:
            self.assertEqual(db.execute("SELECT count(*) FROM slices WHERE category = '隐私隔离'").fetchone()[0], 1)
            self.assertEqual(db.execute("PRAGMA foreign_key_check").fetchall(), [])
        self.assertTrue((archive / source.name).is_file())


if __name__ == "__main__":
    unittest.main()
