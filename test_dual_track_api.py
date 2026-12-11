import asyncio
import json
import unittest
from contextlib import nullcontext
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event
from types import SimpleNamespace
from unittest.mock import patch

import httpx

import dispatcher
import ring_hub_store as store
import 记忆分流 as routing
from test_consolidation import grade
from test_dispatcher import HEADERS, SESSION, eventually
from web_app import create_app


class DualTrackAPITest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        temporary = TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name).resolve()
        self.path = self.root / store.DB_NAME
        self.privacy = self.root / '本地隐私拦截词.txt'
        self.privacy.write_text('敏感词\n小陈\n')
        (self.root / 'API配置.txt').write_text('API_KEY=sample-key\nAUTO_DISPATCH=false\n')
        routing.save_perspective_settings(self.root, {'user_identity': '小陈负责原型与研究',
                                                       'focus_tasks_text': '# 当前主线\n设计原型\n\n调研验证\n'})
        store.initialize(self.path)
        self.slices = [routing.slice_entry('recording', str(i), 'valuable', f'架构章节{i}', '讨论架构的关键转向',
                       f'本场安全完整原话{i}。', '#架构', '高', f'00:0{i}:00.000', f'00:0{i}:30.000', 'demo.wav', [])
                       for i in range(2)]
        self.ids = [item['id'] for item in self.slices]
        self.brain = dict(slice_id=self.ids[-1], slice_ids=self.ids, task_title='架构探索', target_ai='Codex',
                          task_prompt='梳理架构方向与用户问题。', delivery_mode='复杂任务·先出拆解草案',
                          use_web_search=False, thread_kind='brainstorm', awaiting_selection=1,
                          arc_origin='方向多但缺少判断', arc_shift='导师建议先看用户阻力', arc_insight='先做小规模验证',
                          angles=[{'label': '从用户阻力切入', 'prompt': '推演用户阻力与最小验证路径。'},
                                  {'label': '比较架构取舍', 'prompt': '对比两条架构路线的取舍与验证成本。'}])
        self.proposal = dict(topic_tag='#架构探索', focus_line='架构探索与关键用户阻力',
                             reason='本场深入讨论架构方向并出现关键转折', slice_ids=self.ids)
        recording = dict(id='recording', filename='demo.wav', recorded_at='2026-12-10', duration_sec=120,
                         summary='本场探讨架构转向。其他摘要内容。', full_transcript='原始整场逐字稿不应整体注入Codex')
        store.save_recording(self.path, recording, self.slices, dispatches={self.ids[-1]: self.brain},
                             persona_proposals=[self.proposal])
        self.dispatch_id = store.list_dispatches(self.path)[0]['id']
        with store.database(self.path) as db:
            self.proposal_id = db.execute('SELECT id FROM persona_proposals').fetchone()[0]
        app = create_app(self.root, start_watcher=False)
        await self.enterAsyncContext(app.router.lifespan_context(app))
        self.client = await self.enterAsyncContext(httpx.AsyncClient(transport=httpx.ASGITransport(app=app),
                                                                    base_url='http://localhost'))
        await self.wait_worker()

    async def asyncTearDown(self):
        await self.wait_worker()

    async def wait_worker(self):
        def active():
            with dispatcher._workers_lock:
                return self.root in dispatcher._workers
        await eventually(active, lambda value: not value)

    def proposal_status(self):
        with store.database(self.path) as db:
            return db.execute('SELECT status FROM persona_proposals WHERE id=?', (self.proposal_id,)).fetchone()[0]

    def mock_analysis(self, client, provider, model, payload, **kwargs):
        self.assertIn('本场安全完整原话', payload)
        data = json.loads(payload)
        ids = [row['slice_id'] for row in data['slices']]
        document = {'slice_grades': [grade(i, actionable=False, insightful=True) for i in ids],
                    'merged_dispatches': [{**self.brain, 'task_title': '按新画像重新提炼', 'slice_ids': ids, 'slice_id': ids[-1]}],
                    'new_focus_proposals': [{**self.proposal, 'topic_tag': '#交互策略', 'focus_line': '探索交互策略', 'slice_ids': ids}]}
        return kwargs['validator'](json.dumps(document, ensure_ascii=False))

    async def test_state_and_detail_expose_complete_cards_focus_and_pending_proposals(self):
        for path in ('/api/state', '/api/recordings/recording'):
            response = await self.client.get(path)
            self.assertEqual(response.status_code, 200)
            data = response.json()
            self.assertEqual(data['active_focus_tags'], ['#设计原型', '#调研验证'])
            self.assertEqual([item['task_index'] for item in data['active_focus_tasks']], [1, 3])
            self.assertEqual(data['persona_proposals'][0]['id'], self.proposal_id)
            self.assertLessEqual(len(data['persona_digest']), 200)
            self.assertNotIn('小陈', data['persona_digest'])
            card = data['dispatches'][0] if 'dispatches' in data else data['recordings'][0]['dispatches'][0]
            for field in ('thread_kind', 'awaiting_selection', 'arc_origin', 'arc_shift', 'arc_insight', 'angles'):
                self.assertEqual(card[field], self.brain[field])
            self.assertEqual([item['slice_id'] for item in card['slices']], self.ids)
            self.assertEqual(card['slices'][0]['content'], self.slices[0]['content'])
            self.assertIn("default-src 'self'", response.headers['content-security-policy'])

    async def test_ignite_is_atomic_manual_priority_and_duplicate_does_not_wake_twice(self):
        automatic = store.create_dispatch(self.path, self.ids[0], 'Codex', '自动分派', task_prompt='其他执行任务')
        with patch.object(dispatcher, 'wake') as wake:
            result = await self.client.post(f'/api/dispatches/{self.dispatch_id}/ignite', headers=HEADERS,
                                            json={'angle_index': 1, 'custom_thought': '我更担心验证成本'})
            self.assertEqual(result.status_code, 202, result.text)
            dispatch = result.json()['dispatch']
            self.assertEqual((dispatch['awaiting_selection'], dispatch['trigger_mode'], dispatch['status']), (0, '手动派发', '待派发'))
            self.assertIn(self.brain['angles'][1]['prompt'], dispatch['task_prompt'])
            self.assertIn('我更担心验证成本', dispatch['task_prompt'])
            duplicate = await self.client.post(f'/api/dispatches/{self.dispatch_id}/ignite', headers=HEADERS, json={'angle_index': 0})
            self.assertEqual(duplicate.status_code, 409)
            wake.assert_called_once_with(self.root)
        self.assertEqual(store.claim_dispatch(self.path, True)['id'], self.dispatch_id)
        self.assertEqual(store.get_dispatch(self.path, automatic)['status'], '待派发')

    async def test_custom_thought_only_and_validation_recheck_current_privacy_and_sharing(self):
        with patch.object(dispatcher, 'wake') as wake:
            for body, code in (({}, 409), ({'angle_index': -1}, 422), ({'angle_index': True}, 422),
                               ({'angle_index': '1'}, 422), ({'angle_index': 9}, 409),
                               ({'custom_thought': '敏感词'}, 409), ({'custom_thought': '\u0000'}, 409),
                               ({'custom_thought': '字' * 2001}, 422)):
                reply = await self.client.post(f'/api/dispatches/{self.dispatch_id}/ignite', headers=HEADERS, json=body)
                self.assertEqual(reply.status_code, code, reply.text)
                self.assertEqual(store.get_dispatch(self.path, self.dispatch_id)['awaiting_selection'], 1)
            with store.database(self.path) as db, db:
                db.execute('UPDATE slices SET in_mcp=0 WHERE id=?', (self.ids[0],))
            reply = await self.client.post(f'/api/dispatches/{self.dispatch_id}/ignite', headers=HEADERS, json={'angle_index': 0})
            self.assertEqual(reply.status_code, 409)
            wake.assert_not_called()
            with store.database(self.path) as db, db:
                db.execute('UPDATE slices SET in_mcp=1 WHERE id=?', (self.ids[0],))
            reply = await self.client.post(f'/api/dispatches/{self.dispatch_id}/ignite', headers=HEADERS,
                                           json={'angle_index': None, 'custom_thought': '先找最小成本的验证方式'})
            self.assertEqual(reply.status_code, 202, reply.text)
            self.assertIn('先找最小成本', reply.json()['dispatch']['task_prompt'])
            self.assertNotIn('用户选定碰撞角度', reply.json()['dispatch']['task_prompt'])
            wake.assert_called_once()

    async def test_every_mutation_requires_console_header_and_same_origin(self):
        endpoints = [('POST', f'/api/dispatches/{self.dispatch_id}/ignite', {'angle_index': 0}),
                     ('POST', f'/api/persona/proposals/{self.proposal_id}/accept', None),
                     ('POST', f'/api/persona/proposals/{self.proposal_id}/dismiss', None),
                     ('DELETE', '/api/persona/focus/1', None), ('POST', '/api/recordings/recording/reanalyze', None)]
        with patch.object(dispatcher, 'wake') as wake, patch('web_app.reanalyze_recording') as reanalyze:
            for method, path, body in endpoints:
                for headers in ({}, {**HEADERS, 'Origin': 'https://foreign.test'}, {**HEADERS, 'Sec-Fetch-Site': 'cross-site'}):
                    response = await self.client.request(method, path, headers=headers, json=body)
                    self.assertEqual(response.status_code, 403)
            wake.assert_not_called()
            reanalyze.assert_not_called()
        self.assertEqual(self.proposal_status(), 'pending')

    async def test_accept_is_concurrent_idempotent_and_refreshes_confirmed_digest(self):
        with patch.object(dispatcher, 'wake') as wake:
            results = await asyncio.gather(*(self.client.post(f'/api/persona/proposals/{self.proposal_id}/accept', headers=HEADERS)
                                             for _ in range(2)))
            wake.assert_not_called()
        self.assertTrue(all(response.status_code == 200 for response in results))
        self.assertEqual(self.proposal_status(), 'accepted')
        text = (self.root / '我的任务清单.txt').read_text()
        self.assertTrue(text.startswith('# 当前主线\n设计原型\n\n调研验证\n'))
        self.assertEqual(text.count(self.proposal['focus_line']), 1)
        config = routing._dispatch_overrides(self.root)
        self.assertIn('架构探索', config['persona_digest'])
        self.assertLessEqual(len(config['persona_digest']), 200)
        self.assertEqual(results[-1].json()['persona_proposals'], [])
        self.assertEqual((await self.client.post(f'/api/persona/proposals/{self.proposal_id}/dismiss', headers=HEADERS)).status_code, 409)

    async def test_dismiss_is_permanent_deduplicated_and_never_changes_confirmed_focus(self):
        original = (self.root / '我的任务清单.txt').read_bytes()
        for _ in range(2):
            reply = await self.client.post(f'/api/persona/proposals/{self.proposal_id}/dismiss', headers=HEADERS)
            self.assertEqual(reply.status_code, 200, reply.text)
        self.assertEqual(self.proposal_status(), 'dismissed')
        self.assertEqual((self.root / '我的任务清单.txt').read_bytes(), original)
        config = routing._dispatch_overrides(self.root)
        self.assertEqual(config['dismissed_topics'], [self.proposal['topic_tag']])
        self.assertNotIn('架构探索', config['persona_digest'])
        self.assertEqual(routing.validate_focus_proposals([self.proposal], [self.brain], routing.privacy_words(self.root),
                                                        dismissed_topics=config['dismissed_topics']), [])

    async def test_newly_accepted_focus_survives_digest_budget_with_a_long_existing_profile(self):
        routing.save_task_list(self.root, ['核心主线' + str(i) + '深入研究' * 20 for i in range(12)])
        reply = await self.client.post(f'/api/persona/proposals/{self.proposal_id}/accept', headers=HEADERS)
        self.assertEqual(reply.status_code, 200, reply.text)
        digest = routing._dispatch_overrides(self.root)['persona_digest']
        self.assertLessEqual(len(digest), 200)
        self.assertIn('架构探索', digest)
        self.assertIn('核心主线0', digest)

    async def test_delete_focus_preserves_comments_and_stable_indexes_for_duplicate_click(self):
        for expected in (True, False):
            reply = await self.client.delete('/api/persona/focus/1', headers=HEADERS)
            self.assertEqual(reply.status_code, 200, reply.text)
            self.assertEqual(reply.json()['removed'], expected)
            self.assertEqual(reply.json()['active_focus_tags'], ['#调研验证'])
            self.assertEqual(reply.json()['active_focus_tasks'][0]['task_index'], 3)
        self.assertEqual(routing.read_task_list(self.root), ['调研验证'])
        self.assertTrue((self.root / '我的任务清单.txt').read_text().startswith('# 当前主线\n'))
        self.assertNotIn('设计原型', routing._dispatch_overrides(self.root)['persona_digest'])
        self.assertEqual((await self.client.delete('/api/persona/focus/0', headers=HEADERS)).status_code, 404)

    async def test_profile_file_failure_rolls_back_task_file_and_proposal_status(self):
        paths = [self.root / '我的任务清单.txt', self.root / '.底座数据' / '分发配置.json']
        original = [path.read_bytes() for path in paths]
        atomic_write = routing._atomic_text
        def fail_config(path, text):
            if path == paths[-1]:
                raise OSError('模拟磁盘写入失败')
            atomic_write(path, text)
        with patch.object(routing, '_atomic_text', side_effect=fail_config):
            response = await self.client.post(f'/api/persona/proposals/{self.proposal_id}/accept', headers=HEADERS)
        self.assertEqual(response.status_code, 409)
        self.assertEqual(self.proposal_status(), 'pending')
        self.assertEqual([path.read_bytes() for path in paths], original)

    async def test_current_privacy_filters_proposals_card_arcs_angles_and_focus(self):
        with store.database(self.path) as db, db:
            db.execute("UPDATE persona_proposals SET reason='敏感词' WHERE id=?", (self.proposal_id,))
            db.execute("UPDATE slice_dispatches SET arc_shift='敏感词' WHERE id=?", (self.dispatch_id,))
        for url in ('/api/state', '/api/recordings/recording'):
            response = await self.client.get(url)
            self.assertNotIn('敏感词', response.text)
            self.assertEqual(response.json()['persona_proposals'], [])
            tasks = response.json().get('dispatches') or response.json()['recordings'][0]['dispatches']
            self.assertNotIn('angles', tasks[0])
            self.assertNotIn('task_prompt', tasks[0])
        reply = await self.client.post(f'/api/persona/proposals/{self.proposal_id}/accept', headers=HEADERS)
        self.assertEqual(reply.status_code, 409)
        self.assertEqual(self.proposal_status(), 'pending')
        with patch.object(dispatcher, 'wake') as wake:
            reply = await self.client.post(f'/api/dispatches/{self.dispatch_id}/ignite', headers=HEADERS, json={'angle_index': 0})
            self.assertEqual(reply.status_code, 409)
            wake.assert_not_called()
        self.assertEqual(store.get_dispatch(self.path, self.dispatch_id)['awaiting_selection'], 1)

    async def test_dual_prompts_and_thread_titles_with_minimal_safe_context(self):
        row = store.get_dispatch(self.path, self.dispatch_id)
        folder = self.root / dispatcher.OUTPUT_DIRECTORY / f'dispatch-{self.dispatch_id}'
        old_prefix = '先产出一页结构化的可行方案对比与推进拆解草案，再等待用户确认。\n'
        brain = dispatcher._prompt_for({**row, 'task_prompt': old_prefix + row['task_prompt']}, self.root, folder)
        self.assertNotIn(old_prefix, brain)
        self.assertIn('对齐理解（3句话内）', brain)
        self.assertIn('本轮不生成文档，不写文件', brain)
        self.assertIn('抛球等用户接话', brain)
        self.assertNotIn('任务拆解与可行推进草案.md', brain)
        self.assertIn('不要调用 keyword 检索历史录音', brain)
        self.assertNotIn('原始整场逐字稿', brain)
        self.assertNotIn('其他摘要内容', brain)
        self.assertNotIn('小陈', brain)
        self.assertIn('负责原型与研究', brain)
        execution = dispatcher._prompt_for({**row, 'thread_kind': 'execution', 'delivery_mode': '直接交付成品'}, self.root, folder)
        self.assertIn('直接在授权产出目录交付目标成品文件', execution)
        self.assertNotIn('对齐理解（3句话内）', execution)
        calls = []
        server = SimpleNamespace(call=lambda method, params: calls.append((method, params)))
        for kind in ('execution', 'brainstorm'):
            dispatcher._name_thread(server, SESSION, self.dispatch_id, '架构探索', kind)
        self.assertEqual([item[1]['name'] for item in calls], ['⚡ 指环执行 · 架构探索', '🧭 指环碰撞 · 架构探索'])

    async def test_ignite_runs_conversation_turn_without_files_and_closes_all_ledger_entries(self):
        calls = []
        opening = '我读完了完整原话，理解转向是先验证用户阻力。我们可以比较轻量实验与架构原型，你想先验证哪项假设？'
        folder = self.root / dispatcher.OUTPUT_DIRECTORY / f'dispatch-{self.dispatch_id}'
        active = 'ring_dispatch'
        def call(method, params):
            nonlocal active
            calls.append((method, params))
            if method == 'project/list':
                return {'data': [], 'nextCursor': None}
            if method in ('thread/start','thread/resume'):
                return {'thread': {'id': SESSION, 'source': 'vscode'}, 'cwd': str(folder), 'approvalPolicy': 'never',
                        'activePermissionProfile': {'id': active},
                        'sandbox': {'type': 'readOnly', 'writableRoots': [str(folder if active=='ring_dispatch' else folder.parent)], 'networkAccess': False,
                                    'excludeTmpdirEnvVar': True, 'excludeSlashTmp': True}}
            if method == 'thread/settings/update':
                active = params['permissions']
            if method == 'turn/start':
                return {'turn': {'id': 'turn'}}
            return {}
        events = [{'method': 'item/completed', 'params': {'threadId': SESSION, 'turnId': 'turn',
                   'item': {'type': 'agentMessage', 'text': opening}}},
                  {'method': 'turn/completed', 'params': {'threadId': SESSION, 'turn': {'id': 'turn', 'status': 'completed'}}}]
        server = SimpleNamespace(call=call, events=lambda deadline: iter(events))
        with patch.object(dispatcher, '_codex_executable', return_value='/fake/codex'), \
             patch.object(dispatcher, '_isolated_settings', return_value=[]), \
             patch.object(dispatcher, 'app_server', return_value=nullcontext(server)):
            response = await self.client.post(f'/api/dispatches/{self.dispatch_id}/ignite', headers=HEADERS,
                                              json={'angle_index': 0})
            self.assertEqual(response.status_code, 202)
            await self.wait_worker()
        dispatch = store.get_dispatch(self.path, self.dispatch_id)
        self.assertEqual(dispatch['status'], '已完成')
        self.assertEqual(dispatch['session_id'], SESSION)
        self.assertEqual(dispatch['output_path'], '')
        self.assertEqual(list(folder.iterdir()), [])
        with store.database(self.path) as db:
            self.assertEqual({row[0] for row in db.execute('SELECT slice_id FROM usage_ledger')}, set(self.ids))
        title = next(params['name'] for method, params in calls if method == 'thread/name/set')
        self.assertEqual(title, '🧭 指环碰撞 · 架构探索')
        prompt = next(params['input'][0]['text'] for method, params in calls if method == 'turn/start')
        self.assertIn(self.brain['angles'][0]['prompt'], prompt)

    async def test_reanalyze_uses_latest_accepted_profile_and_refreshes_cards_and_proposals(self):
        await self.client.post(f'/api/persona/proposals/{self.proposal_id}/accept', headers=HEADERS)
        payloads = []
        def reply(*args, **kwargs):
            payloads.append(args[3])
            return self.mock_analysis(*args, **kwargs)
        with patch.object(routing, 'open_client'), patch.object(routing, 'ask_cloud', side_effect=reply), \
             patch.object(dispatcher, 'wake') as wake:
            response = await self.client.post('/api/recordings/recording/reanalyze', headers=HEADERS)
            self.assertEqual(response.status_code, 200, response.text)
            wake.assert_called_once_with(self.root)
        self.assertIn('架构探索与关键用户阻力', payloads[0])
        self.assertEqual(store.get_dispatch(self.path, self.dispatch_id)['status'], '无需派发')
        newest = response.json()['dispatches'][0]
        self.assertEqual(newest['task_title'], '按新画像重新提炼')
        self.assertEqual(newest['awaiting_selection'], 1)
        self.assertEqual(response.json()['persona_proposals'][0]['topic_tag'], '#交互策略')
        self.assertEqual(self.proposal_status(), 'accepted')

    async def test_reanalyze_running_and_concurrent_requests_are_rejected_safely(self):
        store.update_dispatch_status(self.path, self.dispatch_id, '执行中')
        with patch.object(routing, 'open_client') as client:
            response = await self.client.post('/api/recordings/recording/reanalyze', headers=HEADERS)
            self.assertEqual(response.status_code, 409)
            client.assert_not_called()
        store.update_dispatch_status(self.path, self.dispatch_id, '待派发')
        started, release = Event(), Event()
        def reply(*args, **kwargs):
            started.set()
            if not release.wait(5):
                raise RuntimeError('Test release timed out')
            return self.mock_analysis(*args, **kwargs)
        with patch.object(routing, 'open_client'), patch.object(routing, 'ask_cloud', side_effect=reply), \
             patch.object(dispatcher, 'wake') as wake:
            first = asyncio.create_task(self.client.post('/api/recordings/recording/reanalyze', headers=HEADERS))
            try:
                await eventually(started.is_set, bool)
                second = await self.client.post('/api/recordings/recording/reanalyze', headers=HEADERS)
                self.assertEqual(second.status_code, 409)
            finally:
                release.set()
            self.assertEqual((await first).status_code, 200)
            wake.assert_called_once()
        self.assertEqual((await self.client.post('/api/recordings/missing/reanalyze', headers=HEADERS)).status_code, 404)


if __name__ == '__main__':
    unittest.main()
