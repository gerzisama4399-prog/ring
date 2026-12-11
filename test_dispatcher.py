import asyncio
import io
import json
import shlex
import sqlite3
import subprocess
import sys
import time
import unittest
from contextlib import nullcontext
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import patch

import httpx
from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client

import dispatcher
from ring_hub_store import (
    DB_NAME, create_dispatch, database, get_dispatch, initialize, list_dispatches, record_absorption, save_recording,
    update_dispatch_status,
)
from web_app import create_app


SESSION = "01234567-89ab-4cde-8123-456789abcdef"
RESULT = "已生成设备校准检查清单并写入产出目录。"
HEADERS = {"X-Ring-Console": "1", "Origin": "http://localhost"}
WEBHOOK = "https://example.test/hook?token=fixture-only"
ROOT = Path(__file__).resolve().parent


async def eventually(get, predicate):
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        item = get()
        if predicate(item):
            return item
        await asyncio.sleep(0.01)
    raise AssertionError("Timed out waiting for the expected dispatch state")


class DispatchTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        temp = TemporaryDirectory(prefix="ring hub 'dispatch'-")
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name).resolve()
        self.path = self.root / DB_NAME
        self.privacy = self.root / "本地隐私拦截词.txt"
        self.privacy.write_text("保险凭证\n", encoding="utf-8")
        (self.root / "API配置.txt").write_text("AUTO_DISPATCH=false\n", encoding="utf-8")
        initialize(self.path)
        recording = dict(id="recording", filename="test.wav", recorded_at="2026-12-04 09:00", duration_sec=5,
                         summary="设备校准", full_transcript="请编写设备校准清单。")
        slices = [dict(id=slice_id, recording_id="recording", title="设备校准", summary="需要准备校准清单。",
                       content=content, topic_tag="#校准", importance="中", start_time="00:00:00.000",
                       end_time="00:00:05.000", category=category, in_mcp=shared)
                  for slice_id, content, category, shared in (
                      ("public", "请编写设备校准清单。", "已匹配任务", 1),
                      ("other", "请安排设备校准日程。", "高价值待建档", 1),
                      ("private", "纯本地记录。", "隐私隔离", 0),
                      ("blocked", "请保留保.险凭证。", "已匹配任务", 1),
                  )]
        save_recording(self.path, recording, slices)
        app = create_app(self.root, start_watcher=False)
        await self.enterAsyncContext(app.router.lifespan_context(app))
        self.client = await self.enterAsyncContext(httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://localhost",
        ))
        await self.wait_for_worker()

    async def asyncTearDown(self):
        await self.wait_for_worker()

    async def wait_for_worker(self):
        def active():
            with dispatcher._workers_lock:
                return self.root in dispatcher._workers
        await eventually(active, lambda value: not value)

    async def wait_for(self, dispatch_id, status):
        return await eventually(lambda: get_dispatch(self.path, dispatch_id), lambda row: row["status"] == status)

    def ledger(self):
        with database(self.path, readonly=True) as db:
            return [dict(row) for row in db.execute("SELECT * FROM usage_ledger ORDER BY id")]

    def fake_codex(self, *, failure=False):
        path = self.root / "codex stub"
        program = f"""#!{sys.executable}
import json, sys, time
from pathlib import Path

if 'mcp' in sys.argv:
    print('[]')
    sys.exit(0)

def emit(message):
    print(json.dumps(message), flush=True)

folder = Path.cwd()
project = Path({str(self.root)!r})
thread = {{'id': {SESSION!r}, 'source': 'vscode', 'cwd': str(Path.cwd())}}
active_profile = 'ring_dispatch'
for line in sys.stdin:
    request = json.loads(line)
    if 'id' not in request:
        continue
    method = request['method']
    params = request.get('params', {{}})
    result = {{}}
    if method == 'project/list':
        result = {{'data': [{{'id': 'test-project', 'roots': [{{'path': str(project)}}]}}]}}
    if method in ('thread/start','thread/resume'):
        if method == 'thread/start':
            assert params['cwd'] == str(Path.cwd()) and params['projectId'] == 'test-project'
        result = {{'thread': thread, 'cwd': str(Path.cwd()), 'approvalPolicy': 'never',
                   'activePermissionProfile': {{'id': active_profile}},
                   'sandbox': {{'type': 'workspaceWrite', 'writableRoots': [str(folder if active_profile == 'ring_dispatch' else folder.parent)], 'networkAccess': False,
                                'excludeTmpdirEnvVar': True, 'excludeSlashTmp': True}}}}
    if method == 'thread/settings/update':
        active_profile = params.get('permissions', 'builtin')
    if method == 'turn/start':
        report = {{'args': sys.argv[1:], 'prompt': params['input'][0]['text'], 'cwd': str(Path.cwd())}}
        (project / 'child-args.json').write_text(json.dumps(report), encoding='utf-8')
        result = {{'turn': {{'id': 'turn-test'}}}}
    emit({{'id': request['id'], 'result': result}})
    if method != 'turn/start':
        continue
    turn = {{'id': 'turn-test', 'status': 'completed'}}
    if {failure!r}:
        turn.update(status='failed', error={{'message': '模拟 CLI 无法完成任务'}})
    else:
        for _ in range(500):
            if (project / 'finish').exists():
                break
            time.sleep(0.01)
        else:
            sys.exit(9)
        (folder / '清单.md').write_text('# 校准清单', encoding='utf-8')
        (folder / 'escape').symlink_to(Path.cwd() / 'API配置.txt')
        emit({{'method': 'item/completed', 'params': {{'threadId': thread['id'], 'turnId': turn['id'],
              'item': {{'type': 'agentMessage', 'text': {RESULT!r}}}}}}})
    emit({{'method': 'turn/completed', 'params': {{'threadId': thread['id'], 'turn': turn}}}})
"""
        path.write_text(program, encoding="utf-8")
        path.chmod(0o700)
        return path

    async def test_background_codex_state_receipt_output_and_resume(self):
        executable = self.fake_codex()
        suggested = create_dispatch(self.path, "public", "Codex", "自动分派", task_prompt="编写设备校准清单。")
        with patch.object(dispatcher, "_codex_executable", return_value=str(executable)):
            try:
                accepted = await self.client.post("/api/slices/public/dispatch", headers=HEADERS,
                                                  json={"note": "列出复核项"})
                self.assertEqual(accepted.status_code, 202, accepted.text)
                dispatch_id = accepted.json()["dispatch"]["id"]
                running = await eventually(lambda: get_dispatch(self.path, dispatch_id),
                                           lambda row: row["session_id"] == SESSION)
                self.assertEqual(running["status"], "执行中")
                self.assertEqual(get_dispatch(self.path, suggested)["status"], "无需派发")
                active = await self.client.get("/api/state")
                public = next(item for item in active.json()["shared"] if item["slice_id"] == "public")
                self.assertEqual(public["dispatch"]["session_id"], SESSION)
                self.assertEqual(active.json()["dispatch_config"], {"auto_dispatch": False, "has_webhook": False})
                duplicate = await self.client.post("/api/slices/public/dispatch", headers=HEADERS)
                self.assertEqual(duplicate.status_code, 409)
                self.assertEqual(self.ledger(), [])
            finally:
                (self.root / "finish").touch()
            complete = await self.wait_for(dispatch_id, "已完成")
            workdir = self.root / dispatcher.OUTPUT_DIRECTORY / f"dispatch-{dispatch_id}"
            self.assertEqual(complete["result_summary"], RESULT)
            self.assertEqual(complete["output_path"], str(workdir / "清单.md"))
            launch = json.loads((self.root / "child-args.json").read_text())
            args = launch["args"]
            self.assertEqual(launch["cwd"], str(workdir))
            self.assertIn("app-server", args)
            self.assertIn('approval_policy="never"', args)
            self.assertIn('sandbox_mode="workspace-write"', args)
            self.assertTrue(any("--dispatch-slice-id" in option for option in args))
            for part in ("指环终端总调度助手", "编写设备校准清单", "列出复核项", "get_mcp_slices", "confirm_slice_absorbed"):
                self.assertIn(part, launch["prompt"])
            ledger, = self.ledger()
            self.assertEqual((ledger["ai_name"], ledger["absorption_summary"]), ("Codex", RESULT))

            detail = await self.client.get("/api/recordings/recording")
            self.assertEqual(detail.status_code, 200, detail.text)
            self.assertEqual(next(item for item in detail.json()["slices"] if item["id"] == "public")["dispatch"],
                             {**complete, "slice_ids": ["public"], "angles": []})
            discovery = subprocess.CompletedProcess([], 0, '[{"name":"other_mcp","enabled":true}]', "")
            opened = subprocess.CompletedProcess([], 0, "", "")
            with (patch.object(dispatcher.sys, "platform", "darwin"),
                  patch.object(dispatcher.subprocess, "run", side_effect=[discovery, opened]) as run):
                result = await self.client.post(f"/api/dispatches/{dispatch_id}/continue-codex", headers=HEADERS,
                                                json={"surface": "terminal"})
            self.assertEqual(result.status_code, 200, result.text)
            payload = result.json()
            self.assertTrue(payload["window_opened"])
            argv = run.call_args.args[0]
            self.assertEqual(argv[:3], ["/usr/bin/osascript", "-e", dispatcher.TERMINAL_SCRIPT])
            command = shlex.split(argv[3])
            self.assertEqual(command[:4], ["cd", "--", str(self.root), "&&"])
            self.assertEqual(command[command.index(str(executable)) + 1], "resume")
            self.assertEqual(command[-1], SESSION)
            self.assertIn("mcp_servers.other_mcp.enabled=false", command)

        update_dispatch_status(self.path, dispatch_id, "已完成", session_id="bad; echo injected")
        invalid = await self.client.post(f"/api/dispatches/{dispatch_id}/continue-codex", headers=HEADERS)
        self.assertEqual(invalid.status_code, 409)

    async def test_codex_keeps_existing_mcp_receipt_and_reports_failed_turn(self):
        receipt = "已从切片整理出任务清单，供后续复核。"
        record_absorption(self.path, "public", "Codex", receipt, lambda _: True)
        (self.root / "finish").touch()
        with patch.object(dispatcher, "_codex_executable", return_value=str(self.fake_codex())):
            result = await self.client.post("/api/slices/public/dispatch", headers=HEADERS)
            await self.wait_for(result.json()["dispatch"]["id"], "已完成")
        self.assertEqual([row["absorption_summary"] for row in self.ledger()], [receipt])
        await self.wait_for_worker()
        with patch.object(dispatcher, "_codex_executable", return_value=str(self.fake_codex(failure=True))):
            result = await self.client.post("/api/slices/other/dispatch", headers=HEADERS)
            failed = await self.wait_for(result.json()["dispatch"]["id"], "失败")
        self.assertIn("模拟 CLI 无法完成任务", failed["result_summary"])

    async def test_desktop_migration_reuses_busy_fork_and_guards_terminal_handoff(self):
        dispatch_id = create_dispatch(self.path, "public", "Codex", "手动派发", status="已完成")
        old_session = "f1234567-89ab-4cde-8123-456789abcdef"
        update_dispatch_status(self.path, dispatch_id, "已完成", session_id=old_session, result_summary=RESULT)
        original = get_dispatch(self.path, dispatch_id)
        folder = dispatcher._workdir(self.root, dispatch_id, create=True)
        old = {"id": old_session, "source": "exec", "cwd": str(folder)}
        native = {"id": SESSION, "source": "vscode", "cwd": str(self.root)}
        fork = {"thread": native, "cwd": str(self.root), "approvalPolicy": "never",
                "activePermissionProfile": {"id": "ring_dispatch"},
                "sandbox": {"type": "workspaceWrite", "writableRoots": [str(folder)], "networkAccess": False,
                            "excludeTmpdirEnvVar": True, "excludeSlashTmp": True}}
        calls = []
        active = 'ring_dispatch'

        def call(method, params):
            nonlocal active
            calls.append(method)
            if method == "thread/read":
                return {"thread": old if params["threadId"] == old_session else native}
            if method == "thread/fork":
                return fork
            if method == 'thread/settings/update':
                active = params.get('permissions', 'builtin')
            if method == 'thread/resume':
                return {**fork, 'activePermissionProfile': {'id':active},
                        'sandbox': {**fork['sandbox'], 'writableRoots': [str(folder.parent) if active != 'ring_dispatch' else str(folder)]}}
            return {}

        server = SimpleNamespace(call=call)
        route = f"/api/dispatches/{dispatch_id}/continue-codex"
        with (patch.object(dispatcher, "desktop_bundle", return_value=Path("/Applications/ChatGPT.app")),
              patch.object(dispatcher.sys, "platform", "darwin"),
              patch.object(dispatcher, "_codex_executable", return_value="/test/codex"),
              patch.object(dispatcher, "_isolated_settings", return_value=[]),
              patch.object(dispatcher, "app_server", side_effect=lambda *_: nullcontext(server)),
              patch.object(dispatcher, "open_desktop") as open_client):
            with patch.object(dispatcher, "replace_dispatch_session", side_effect=sqlite3.OperationalError("locked")):
                blocked = await self.client.post(route, headers=HEADERS)
            self.assertFalse(blocked.json()["desktop_opened"])
            self.assertEqual(get_dispatch(self.path, dispatch_id), original)
            opened = await self.client.post(route, headers=HEADERS)
            self.assertTrue(opened.json()["desktop_opened"])
            self.assertEqual(calls.count("thread/fork"), 1)
            open_client.assert_called_once_with(Path("/Applications/ChatGPT.app"), f"codex://threads/{SESSION}")
            self.assertEqual(get_dispatch(self.path, dispatch_id), {**original, "session_id": SESSION})
            terminal = await self.client.post(route, headers=HEADERS, json={"surface": "terminal"})
            self.assertTrue(terminal.json()["confirm_terminal"])
            with dispatcher._handoff(self.root, dispatch_id):
                concurrent = await self.client.post(route, headers=HEADERS)
            self.assertEqual(concurrent.status_code, 409)

    async def test_manual_missing_cli_and_webhook_configuration(self):
        with patch.object(dispatcher, "_codex_executable", return_value=None):
            result = await self.client.post("/api/slices/public/dispatch", headers=HEADERS)
            failed = await self.wait_for(result.json()["dispatch"]["id"], "失败")
            self.assertIn("找不到 codex", failed["result_summary"])
        result = await self.client.post("/api/slices/public/dispatch", headers=HEADERS, json={"target_ai": "Webhook助理"})
        failed = await self.wait_for(result.json()["dispatch"]["id"], "失败")
        self.assertIn("请先在指环终端设置外部 AI Webhook 地址", failed["result_summary"])
        self.assertEqual(self.ledger(), [])

    async def test_webhook_automatic_manual_reassignment_and_privacy(self):
        result = await self.client.put("/api/dispatch-config", json={"auto_dispatch": True})
        self.assertEqual(result.status_code, 403)
        result = await self.client.put("/api/dispatch-config", headers=HEADERS, json={"webhook_url": "file:///etc/passwd"})
        self.assertEqual(result.status_code, 422)
        result = await self.client.put("/api/dispatch-config", headers=HEADERS,
                                       json={"auto_dispatch": False, "webhook_url": WEBHOOK})
        self.assertEqual(result.json(), {"auto_dispatch": False, "has_webhook": True})
        pending = create_dispatch(self.path, "other", "Webhook助理", "自动分派", task_prompt="安排设备校准日程。")
        unsafe = create_dispatch(self.path, "blocked", "Webhook助理", "自动分派", task_prompt="处理记录。")
        dispatcher.wake(self.root)
        await self.wait_for_worker()
        self.assertEqual(get_dispatch(self.path, pending)["status"], "待派发")
        for slice_id, note in (("private", ""), ("blocked", ""), ("public", "需要保.险凭证")):
            rejected = await self.client.post(f"/api/slices/{slice_id}/dispatch", headers=HEADERS,
                                              json={"note": note, "target_ai": "Webhook助理"})
            self.assertEqual(rejected.status_code, 409)
        bad_origin = await self.client.post("/api/slices/public/dispatch", headers={**HEADERS, "Origin": "https://foreign.test"})
        self.assertEqual(bad_origin.status_code, 403)

        requests = []

        def fake_http(_opener, request, timeout):
            requests.append((request.full_url, request.get_method(), json.loads(request.data), timeout))
            result = io.BytesIO('{"result_summary":"已建立设备校准日程并发出会议提醒。"}'.encode())
            result.status = 200
            return result

        with patch.object(dispatcher.urllib.request.OpenerDirector, "open", fake_http):
            suggested = create_dispatch(self.path, "public", "Codex", "自动分派", task_prompt="编写设备校准清单。")
            manual = await self.client.post("/api/slices/public/dispatch", headers=HEADERS,
                                            json={"target_ai": "Webhook助理", "note": "先发送给协作平台"})
            await self.wait_for(manual.json()["dispatch"]["id"], "已完成")
            self.assertEqual(get_dispatch(self.path, suggested)["status"], "无需派发")
            self.assertEqual(get_dispatch(self.path, pending)["status"], "待派发")
            enabled = await self.client.put("/api/dispatch-config", headers=HEADERS, json={"auto_dispatch": True})
            self.assertEqual(enabled.json(), {"auto_dispatch": True, "has_webhook": True})
            await self.wait_for(pending, "已完成")
            blocked = await self.wait_for(unsafe, "失败")
        self.assertIn("隐私", blocked["result_summary"])
        self.assertEqual([row[2]["slice_id"] for row in requests], ["public", "other"])
        self.assertEqual(requests[0][:2], (WEBHOOK, "POST"))
        self.assertEqual({key: requests[0][2][key] for key in ("slice_id", "title", "summary", "content", "task_prompt")}, {
            "slice_id": "public", "title": "设备校准", "summary": "需要准备校准清单。",
            "content": "请编写设备校准清单。", "task_prompt": "编写设备校准清单。\n用户补充说明：先发送给协作平台",
        })
        self.assertEqual(requests[0][2]["slice_ids"], ["public"])
        self.assertEqual([row["ai_name"] for row in self.ledger()], ["Webhook助理", "Webhook助理"])
        state = await self.client.get("/api/state")
        self.assertNotIn("fixture-only", state.text)
        self.assertEqual(len(list_dispatches(self.path, "private")), 0)

    def joint_dispatch(self, status="待派发"):
        identifier = create_dispatch(self.path, "other", "Codex", "手动派发", status=status, task_prompt="整理两段校准方案。")
        with database(self.path) as db, db:
            db.execute("""UPDATE slice_dispatches SET slice_ids_json=?,task_title='校准联合工单',
                       delivery_mode='复杂任务·先出拆解草案',use_web_search=1 WHERE id=?""",
                       (json.dumps(["public", "other"]), identifier))
            db.execute("UPDATE slices SET importance='低',importance_reason='仅留档',skip_reason='纯背景' WHERE id='public'")
        return identifier

    async def test_multi_slice_mcp_keyword_history_and_joint_ledger(self):
        from ring_hub_store import complete_dispatch
        identifier = self.joint_dispatch(status="执行中")
        history = dict(id="history-recording", filename="history.wav", recorded_at="2026-12-01", duration_sec=2,
                       summary="历史校准", full_transcript="历史校准背景。")
        with database(self.path, readonly=True) as db:
            sample = dict(db.execute("SELECT * FROM slices WHERE id='public'").fetchone())
        save_recording(self.path, history, [{**sample, "id":"history", "recording_id":history["id"]}])
        params = StdioServerParameters(command=sys.executable, args=["-B",str(ROOT / "mcp_server.py"),"--db",str(self.path),
                                       "--dispatch-slice-ids",json.dumps(["other","public"])])
        async with stdio_client(params) as (read, write), ClientSession(read, write) as session:
            await session.initialize()
            result = await session.call_tool("get_mcp_slices", {"slice_ids":["other","public"],"limit":1})
            self.assertEqual({item["slice_id"] for item in result.structuredContent["slices"]}, {"public","other"})
            self.assertTrue((await session.call_tool("get_mcp_slices", {"slice_ids":["public","history"]})).isError)
            result = await session.call_tool("get_mcp_slices", {"keyword":"校准"})
            found = {item["slice_id"] for item in result.structuredContent["slices"]}
            self.assertIn("history", found)
            self.assertFalse(found.intersection({"private","blocked"}))
            result = await session.call_tool("confirm_slice_absorbed", {"slice_id":"other","ai_name":"Codex","absorption_summary":RESULT})
            self.assertFalse(result.isError)
        self.assertEqual({row["slice_id"] for row in self.ledger()}, {"public","other"})
        complete_dispatch(self.path, identifier, RESULT, "", dispatcher.safety_check(self.root))
        self.assertEqual(len(self.ledger()), 2)
        self.assertEqual(get_dispatch(self.path, identifier)["status"], "已完成")
        detail = (await self.client.get('/api/recordings/recording')).json()
        task = detail['dispatches'][0]
        self.assertEqual(task['slice_ids'], ['public','other'])
        self.assertEqual({row['slice_id'] for row in task['slices']}, {'public','other'})
        self.assertEqual(task['delivery_mode'], '复杂任务·先出拆解草案')
        self.assertEqual((await self.client.get('/api/state')).json()['recordings'][0]['dispatches'][0]['id'], identifier)
        self.assertEqual(next(row for row in detail['slices'] if row['id']=='public')['dispatch']['id'], identifier)

    async def test_progress_events_and_privacy_filter(self):
        identifier = self.joint_dispatch(status="执行中")
        write = dispatcher._progress_writer(self.root, identifier)
        observed = []
        items = [dict(type="mcpToolCall",tool="get_mcp_slices"), dict(type="webSearch"),
                 dict(type="fileChange"), dict(type="mcpToolCall",tool="confirm_slice_absorbed")]
        def events(deadline):
            for item in items:
                time.sleep(0.26)
                yield {"method":"item/started","params":{"threadId":SESSION,"turnId":"turn","item":item}}
                observed.append(get_dispatch(self.path, identifier)['progress_note'])
            yield {"method":"item/completed","params":{"threadId":SESSION,"turnId":"turn",'item':{'type':'agentMessage','text':RESULT}}}
            yield {'method':'turn/completed','params':{'threadId':SESSION,'turn':{'id':'turn','status':'completed'}}}
        result = dispatcher._wait_for_turn(SimpleNamespace(events=events), SESSION, 'turn', progress=write, member_count=2)
        self.assertEqual(result, RESULT)
        self.assertEqual(observed, ['正在读取2条关联切片…','正在联网检索公开资料…','正在撰写任务产物文件…','正在写回总账回执…'])
        time.sleep(0.26)
        self.privacy.write_text('保险凭证\n联网\n')
        write('正在联网检索公开资料…')
        self.assertEqual(get_dispatch(self.path, identifier)['progress_note'], observed[-1])
        self.assertTrue(all(len(note)<=18 for note in observed))

    async def test_running_cancel_cross_process_and_queue_continues(self):
        with patch.object(dispatcher, '_codex_executable', return_value=str(self.fake_codex())):
            try:
                result = await self.client.post('/api/slices/public/dispatch',headers=HEADERS)
                identifier = result.json()['dispatch']['id']
                await eventually(lambda:get_dispatch(self.path,identifier),lambda row:row['session_id']==SESSION)
                # A different process models the recording watcher owning the active subprocess.
                process = await asyncio.create_subprocess_exec(sys.executable,'-B','-c',
                    'import sys; from pathlib import Path; from ring_hub_store import cancel_dispatch; cancel_dispatch(Path(sys.argv[1]),int(sys.argv[2]))',
                    str(self.path),str(identifier),cwd=ROOT)
                self.assertEqual(await process.wait(),0)
                await self.wait_for_worker()
                stopped = get_dispatch(self.path,identifier)
                self.assertEqual((stopped['status'],stopped['result_summary']),('失败','已由用户手动停止。'))
                self.assertEqual(self.ledger(),[])
                queued = create_dispatch(self.path,'other','Codex','自动分派')
                self.assertEqual((await self.client.post(f'/api/dispatches/{queued}/cancel')).status_code,403)
                self.assertEqual((await self.client.post(f'/api/dispatches/{queued}/cancel',headers=HEADERS)).json()['dispatch']['progress_note'],'已停止')
                (self.root/'finish').touch()
                next_task = await self.client.post('/api/slices/other/dispatch',headers=HEADERS)
                await self.wait_for(next_task.json()['dispatch']['id'],'已完成')
                self.assertEqual({row['slice_id'] for row in self.ledger()},{'other'})
            finally:
                (self.root/'finish').touch()

    async def test_perspective_api_and_manual_low_priority_joint_override(self):
        with patch.object(dispatcher,'wake'):
            settings = {'user_identity':'称呼我，负责保险凭证和设计','focus_tasks_text':'任务1：设计Demo\n保险凭证\n',
                        'allow_web_search':False,'auto_dispatch':False,'webhook_url':WEBHOOK}
            self.assertEqual((await self.client.put('/api/perspective',json=settings)).status_code,403)
            saved = await self.client.put('/api/perspective',headers=HEADERS,json=settings)
            self.assertEqual(saved.status_code,200,saved.text)
            self.assertTrue(saved.json()['privacy_filtered'])
            read = (await self.client.get('/api/perspective')).json()
            self.assertEqual({key:read[key] for key in settings},settings)
            invalid = await self.client.put('/api/perspective',headers=HEADERS,json={'allow_web_search':'yes'})
            self.assertEqual(invalid.status_code,422)
            self.assertEqual((await self.client.put('/api/perspective',headers=HEADERS,json={'webhook_url':'file:///tmp/x'})).status_code,422)
            joint = self.joint_dispatch()
            manual = await self.client.post('/api/slices/public/dispatch',headers=HEADERS,json={'note':'我确认现在推进'})
            self.assertEqual(manual.status_code,202,manual.text)
            row=manual.json()['dispatch']
            self.assertEqual(json.loads(row['slice_ids_json']),['public','other'])
            self.assertEqual(row['trigger_mode'],'手动派发')
            self.assertIn('我确认现在推进',row['task_prompt'])
            self.assertEqual(get_dispatch(self.path,joint)['status'],'无需派发')
            folder=self.root/dispatcher.OUTPUT_DIRECTORY/f"dispatch-{row['id']}"
            prompt=dispatcher._prompt_for(row,self.root,folder)
            self.assertIn('任务拆解与可行推进草案.md',prompt)
            self.assertIn('slice_ids',prompt)
            self.assertIn('keyword',prompt)
            self.assertIn('不要调用 keyword 检索历史录音',prompt)
            self.assertNotIn('涉及过往背景时可通过 keyword',prompt)

    async def test_running_cancel_api_keeps_receipts_empty(self):
        with patch.object(dispatcher,'_codex_executable',return_value=str(self.fake_codex())):
            try:
                accepted=await self.client.post('/api/slices/public/dispatch',headers=HEADERS)
                identifier=accepted.json()['dispatch']['id']
                await eventually(lambda:get_dispatch(self.path,identifier),lambda row:row['session_id']==SESSION)
                response=await self.client.post(f'/api/dispatches/{identifier}/cancel',headers=HEADERS)
                self.assertEqual(response.status_code,200)
                self.assertEqual(response.json()['dispatch']['progress_note'],'已停止')
                await self.wait_for_worker()
                self.assertEqual(self.ledger(),[])
                self.assertEqual(get_dispatch(self.path,identifier)['result_summary'],'已由用户手动停止。')
            finally:
                (self.root/'finish').touch()

    async def test_joint_webhook_payload_all_receipts_and_revocation_redaction(self):
        self.joint_dispatch()
        (self.root/'.底座数据'/'分发配置.json').write_text(json.dumps({'WEBHOOK_URL':WEBHOOK,'AUTO_DISPATCH':False}))
        requests=[]
        def fake_http(opener,request,timeout):
            requests.append(json.loads(request.data))
            response=io.BytesIO(json.dumps({'summary':RESULT}).encode())
            response.status=200
            return response
        with patch.object(dispatcher.urllib.request.OpenerDirector,'open',fake_http):
            accepted=await self.client.post('/api/slices/public/dispatch',headers=HEADERS,json={'target_ai':'Webhook助理'})
            identifier=accepted.json()['dispatch']['id']
            await self.wait_for(identifier,'已完成')
        payload,=requests
        self.assertEqual(payload['slice_ids'],['public','other'])
        self.assertEqual(payload['delivery_mode'],'复杂任务·先出拆解草案')
        self.assertIn('importance_reason',payload)
        self.assertEqual({item['slice_id'] for item in payload['slices']},{'public','other'})
        self.assertEqual({item['slice_id'] for item in self.ledger()},{'public','other'})
        with database(self.path) as db,db:
            db.execute("UPDATE slices SET in_mcp=0 WHERE id='other'")
        state=(await self.client.get('/api/state')).json()
        task=next(row for row in state['shared'] if row['slice_id']=='public')['dispatch']
        self.assertNotIn('task_prompt',task)
        self.assertNotIn('result_summary',task)
        self.assertEqual((await self.client.post('/api/slices/public/dispatch',headers=HEADERS)).status_code,409)

    async def test_joint_completion_rechecks_all_members_atomically(self):
        from ring_hub_store import complete_dispatch
        identifier=self.joint_dispatch(status='执行中')
        with database(self.path) as db,db:
            db.execute("UPDATE slices SET in_mcp=0 WHERE id='other'")
        with self.assertRaises(ValueError):
            complete_dispatch(self.path,identifier,RESULT,'',dispatcher.safety_check(self.root))
        self.assertEqual(self.ledger(),[])
        self.assertEqual(get_dispatch(self.path,identifier)['status'],'执行中')

    async def test_scoped_mcp_allows_only_its_slice_and_codex_receipt(self):
        params = StdioServerParameters(command=sys.executable, args=["-B", str(ROOT / "mcp_server.py"),
                                       "--db", str(self.path), "--dispatch-slice-id", "public"])
        async with stdio_client(params) as (read, write), ClientSession(read, write) as session:
            await session.initialize()
            self.assertEqual({tool.name for tool in (await session.list_tools()).tools},
                             {"get_mcp_slices", "confirm_slice_absorbed"})
            self.assertTrue((await session.call_tool("get_mcp_slices", {"slice_id": "other"})).isError)
            item = await session.call_tool("get_mcp_slices", {"slice_id": "public"})
            self.assertEqual(item.structuredContent["slices"][0]["slice_id"], "public")
            arguments = {"slice_id": "public", "ai_name": "Codex", "absorption_summary": RESULT}
            self.assertTrue((await session.call_tool("confirm_slice_absorbed", {**arguments, "slice_id": "other"})).isError)
            denied = await session.call_tool("confirm_slice_absorbed", {**arguments, "absorption_summary": "记录并整理了保险凭证。"})
            self.assertTrue(denied.isError)
            self.assertFalse((await session.call_tool("confirm_slice_absorbed", arguments)).isError)
            self.assertEqual(len(self.ledger()), 1)


if __name__ == "__main__":
    unittest.main()
