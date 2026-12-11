import json
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

import 记忆分流 as routing
import ring_hub_store as store
from dispatcher import safety_check
from test_consolidation import grade, task
from test_dispatch_routing import Stream, transcript_text


class PersonaArcTest(unittest.TestCase):
    def setUp(self):
        temporary = TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.path = self.root / store.DB_NAME
        (self.root / 'API配置.txt').write_text('API_KEY=sample-key\nAUTO_DISPATCH=false\n')
        (self.root / '本地隐私拦截词.txt').write_text('小陈\n私密词\n')
        routing.save_task_list(self.root, ['穿戴交互研究'])
        self.slices = [routing.slice_entry('recording', str(i), 'valuable', f'新课题讨论{i}', '讨论产品的架构方向',
                       '安全的完整原话。', '#新课题', '低', f'00:{i:02d}:00.000', f'00:{i:02d}:30.000', 'demo.wav', [])
                       for i in range(7)]
        self.ids = [item['id'] for item in self.slices]
        self.candidates = [{**item, 'slice_id': item['id']} for item in self.slices]
        self.recording = dict(id='recording', filename='demo.wav', recorded_at='2026-12-10', duration_sec=420,
                              summary='原有摘要', full_transcript='未经更改的完整原话')
        self.angles = [{'label': '从用户痛点反推', 'prompt': '结合全部关联原话，推演用户的关键阻力与验证路径。'},
                       {'label': '比较架构取舍', 'prompt': '对比两条可行架构路线，明确风险、假设和下一步实验。'}]
        self.brain = task([self.ids[0], self.ids[3]], thread_kind='brainstorm', angles=self.angles,
                          task_title='重新理解新课题的产品架构', arc_origin='早先困惑：缺少方向',
                          arc_shift='后文点拨改变了看法', arc_insight='先验证核心用户阻力')
        self.proposal = dict(topic_tag='#新课题', focus_line='探索新课题的产品架构与用户阻力',
                             reason='本场针对新课题反复讨论并出现方向转折', slice_ids=self.brain['slice_ids'])
        store.initialize(self.path)

    def response(self, cards=None, proposals=None, grades=None):
        return dict(slice_grades=grades if grades is not None else [grade(i) for i in self.ids],
                    merged_dispatches=cards if cards is not None else [self.brain],
                    new_focus_proposals=proposals if proposals is not None else [self.proposal])

    def validate(self, document):
        return routing.validate_consolidation(json.dumps(document, ensure_ascii=False), self.candidates,
                                              routing.privacy_words(self.root), True)

    def save(self, result):
        grades = {item['slice_id']: item for item in result['slice_grades']}
        slices = [{**item, **{key: grades[item['id']][key] for key in ('importance', 'importance_reason', 'skip_reason')}}
                  for item in self.slices]
        store.save_recording(self.path, self.recording, slices,
                             dispatches={item['slice_id']: item for item in result['merged_dispatches']},
                             persona_proposals=result['new_focus_proposals'])

    def test_partial_identity_redaction_and_bounded_confirmed_digest(self):
        identity = '叫我小 陈，负责穿戴交互原型；电话一三九一二三四五六七八；密钥sample-key'
        routing.save_user_perspective_config(self.root, user_identity=identity)
        context = routing.safe_user_context(self.root, routing.privacy_words(self.root))
        self.assertIn('负责穿戴交互原型', context['user_identity'])
        self.assertEqual(context['user_identity'].count('[佩戴者]'), 3)
        self.assertFalse(routing.private_indexes([json.dumps(context, ensure_ascii=False)], routing.privacy_words(self.root)))
        for text in ('Ａ ＢＣ负责设计', 'ß负责设计', '姓名e\u0301负责设计'):
            result = routing.redact_identity(text, ['abc', 'ss', 'é'])
            self.assertIn('负责设计', result)
            self.assertFalse(routing.private_indexes([result], ['abc', 'ss', 'é']))
        routing.save_task_list(self.root, ['主线' + str(i) + '设计' * 20 for i in range(50)] + ['私密词的核心事项'])
        values = routing._dispatch_overrides(self.root)
        self.assertLessEqual(len(values['persona_digest']), 200)
        self.assertNotIn('私密词', values['persona_digest'])
        routing.save_dispatch_config(self.root, dismissed_topics=['#临时杂事'], persona_digest='模型擅自注入的主线')
        self.assertNotIn('擅自注入', routing._dispatch_overrides(self.root)['persona_digest'])
        with self.assertRaises(routing.ProcessingError):
            routing.save_dispatch_config(self.root, dismissed_topics='错误格式')

    def test_background_stitching_brainstorm_without_action_and_hard_exclusions(self):
        grades = [grade(i, actionable=False, core_task=False, urgent=False, importance='低') for i in self.ids]
        grades[0]['owner'] = 'unknown'  # Background alone has no assignable chore.
        grades[3].update(owner='我们', importance='高')
        grades[4]['owner'] = 'other'
        grades[5]['disposition'] = 'superseded'
        result = self.validate(self.response(grades=grades))
        card, = result['merged_dispatches']
        self.assertEqual(card['slice_ids'], [self.ids[0], self.ids[3]])
        self.assertEqual(card['awaiting_selection'], 1)
        self.assertEqual(card['target_ai'], 'Codex')
        self.assertEqual(len(card['angles']), 2)
        self.assertTrue(all(result['slice_grades'][i]['importance'] in ('高', '中') for i in (0, 3)))
        self.assertTrue(all(result['slice_grades'][i]['importance'] == '低' for i in (4, 5)))
        for excluded in (4, 5):
            bad = {**self.brain, 'slice_ids': [self.ids[excluded], self.ids[3]]}
            self.assertEqual(self.validate(self.response(cards=[bad], grades=grades))['merged_dispatches'], [])
        # Execution also keeps its non-actionable background while the anchor remains actionable.
        grades[3] = grade(self.ids[3])
        execution = task(self.brain['slice_ids'])
        self.assertEqual(self.validate(self.response(cards=[execution], grades=grades))['merged_dispatches'][0]['thread_kind'], 'execution')
        self.save(result)
        row, = store.list_dispatches(self.path)
        self.assertEqual((row['thread_kind'], row['awaiting_selection'], row['status']), ('brainstorm', 1, '待派发'))
        with store.database(self.path) as db:
            proposal, = db.execute('SELECT * FROM persona_proposals')
            self.assertEqual(proposal['status'], 'pending')
        self.assertEqual(routing.read_task_list(self.root), ['穿戴交互研究'])

    def test_waiting_queue_never_claims_and_single_atomic_user_selection_releases(self):
        self.save(self.validate(self.response()))
        row, = store.list_dispatches(self.path)
        with store.database(self.path) as db, db:
            db.execute("UPDATE slice_dispatches SET trigger_mode='手动派发'")
        for automatic in (False, True):
            self.assertIsNone(store.claim_dispatch(self.path, automatic))
        with self.assertRaisesRegex(ValueError, '切入角度'):
            store.queue_manual_dispatch(self.path, self.ids[0], 'Codex', '', safety_check(self.root))
        def choose():
            try:
                store.select_dispatch_angle(self.path, row['id'], 1, safety_check(self.root))
                return True
            except ValueError:
                return False
        with ThreadPoolExecutor(max_workers=2) as pool:
            self.assertEqual(list(pool.map(lambda _: choose(), range(2))).count(True), 1)
        claimed = store.claim_dispatch(self.path, False)
        self.assertEqual(claimed['id'], row['id'])
        self.assertIn(self.angles[1]['prompt'], claimed['task_prompt'])
        self.assertIn(self.brain['task_prompt'], claimed['task_prompt'])
        self.assertEqual(claimed['awaiting_selection'], 0)
        self.assertIsNone(store.claim_dispatch(self.path, True))

    def test_selection_rechecks_current_privacy_and_shared_permission(self):
        self.save(self.validate(self.response()))
        row, = store.list_dispatches(self.path)
        (self.root / '本地隐私拦截词.txt').write_text('用户的关键阻力\n')
        with self.assertRaises(ValueError):
            store.select_dispatch_angle(self.path, row['id'], 0, safety_check(self.root))
        self.assertEqual(store.get_dispatch(self.path, row['id'])['awaiting_selection'], 1)
        with store.database(self.path) as db, db:
            db.execute('UPDATE slices SET in_mcp=0 WHERE id=?', (self.ids[0],))
        with self.assertRaisesRegex(ValueError, '收回共享'):
            store.select_dispatch_angle(self.path, row['id'], 1, safety_check(self.root))

    def test_card_cap_normalization_and_fail_closed_privacy(self):
        cards = [task([i], thread_kind='brainstorm', angles=self.angles,
                      arc_origin='起' * 80, arc_shift='转' * 80, arc_insight='结' * 80) for i in self.ids]
        result = self.validate(self.response(cards=cards))
        self.assertEqual(len(result['merged_dispatches']), 4)
        card = result['merged_dispatches'][0]
        self.assertEqual([len(card[key]) for key in ('arc_origin', 'arc_shift', 'arc_insight')], [40, 50, 60])
        for change in ({'arc_origin': '字' * 60 + '私密词'}, {'angles': [{'label': '隐私', 'prompt': '私密词'}, self.angles[1]]},
                       {'angles': self.angles[:1]}, {'thread_kind': '无效类型'}):
            self.assertEqual(self.validate(self.response(cards=[{**self.brain, **change}]))['merged_dispatches'], [])
        self.candidates[0]['in_mcp'] = 0
        self.assertEqual(self.validate(self.response())['merged_dispatches'], [])

    def test_focus_proposals_grounding_dedup_dismissals_and_current_focus(self):
        result = self.validate(self.response(proposals=[self.proposal, self.proposal]))
        self.assertEqual(len(result['new_focus_proposals']), 1)
        for proposal in ({**self.proposal, 'slice_ids': ['missing']}, {**self.proposal, 'reason': '私密词'},
                         {**self.proposal, 'topic_tag': '#穿戴交互研究'}):
            output = routing.validate_consolidation(json.dumps(self.response(proposals=[proposal])), self.candidates,
                                                   ['私密词'], True, focus_tasks=['穿戴交互研究'])
            self.assertEqual(output['new_focus_proposals'], [])
        routing.save_dispatch_config(self.root, dismissed_topics=['#新课题'])
        self.save(result)  # Rechecks a dismissal made after the cloud reply.
        with store.database(self.path) as db:
            self.assertEqual(db.execute('SELECT count(*) FROM persona_proposals').fetchone()[0], 0)

    def test_stream_payload_redacts_identity_and_respects_dismissals(self):
        routing.save_user_perspective_config(self.root, user_identity='小陈负责架构研究')
        routing.save_dispatch_config(self.root, dismissed_topics=['#新课题', '#私密词'])
        payloads = []
        def reply(**kwargs):
            self.assertTrue(kwargs['stream'])
            payloads.append(kwargs['messages'][1]['content'])
            return Stream(json.dumps(self.response()))
        with patch.object(routing, 'open_client') as client:
            client.return_value.__enter__.return_value.chat.completions.create.side_effect = reply
            result = routing.consolidate_recording_plan(self.root, self.slices, {}, 'sample-key', 'bailian', '', {},
                                                       lambda: None, words=routing.privacy_words(self.root))
        self.assertEqual(result['new_focus_proposals'], [])
        self.assertIn('负责架构研究', payloads[0])
        for word in ('小陈', '私密词', 'sample-key'):
            self.assertNotIn(word, payloads[0])

    def test_long_recording_windowed_new_insight_and_cross_time_background(self):
        slices = [routing.slice_entry('long', str(i), 'valuable', f'新课题章节{i}', '核心困惑与导师的启发',
                  '安全原话。', '#新课题', '中', f'00:{i:02d}:00.000', f'00:{i:02d}:30.000', 'demo.wav', [])
                  for i in range(26)]
        ids = [item['id'] for item in slices]
        payloads = []
        def reply(client, provider, model, payload, **kwargs):
            rows = json.loads(payload)['slices']
            payloads.append(rows)
            grades = [grade(item['slice_id'], core_task=False, urgent=False) for item in rows]
            if len(rows) < 26:
                if rows[0]['slice_id'] == ids[0]:
                    grades[0].update(owner='unknown', actionable=False, importance='低')
                    grades[1]['owner'] = 'other'
                    grades[2]['disposition'] = 'superseded'
                doc = self.response(cards=[], proposals=[], grades=grades)
            else:
                grades[0].update(owner='unknown', actionable=False, importance='低')
                grades[-1].update(actionable=False, insightful=True, importance='高')
                brain = {**self.brain, 'slice_id': ids[-1], 'slice_ids': [ids[-1], ids[10], ids[0]]}
                doc = self.response(cards=[brain, task([ids[1]]), task([ids[2]])],
                                    proposals=[{**self.proposal, 'slice_ids': brain['slice_ids']}], grades=grades)
            return kwargs['validator'](json.dumps(doc))
        with patch.object(routing, 'open_client'), patch.object(routing, 'ask_cloud', side_effect=reply):
            result = routing.consolidate_recording_plan(self.root, slices, {}, 'sample-key', 'bailian', '', {},
                                                       lambda: None, words=routing.privacy_words(self.root))
        self.assertEqual(list(map(len, payloads)), [20, 6, 26])
        card, = result['merged_dispatches']
        self.assertEqual(card['slice_ids'], [ids[0], ids[10], ids[-1]])
        self.assertEqual(result['slice_grades'][-1]['importance'], '高')
        self.assertEqual(card['awaiting_selection'], 1)
        self.assertEqual(len(result['new_focus_proposals']), 1)

    def test_chapter_to_joint_card_and_proposal_ingest_pipeline(self):
        memory = self.root / 'memory'
        for folder in routing.DIRECTORIES.values():
            (memory / folder).mkdir(parents=True)
        transcript = self.root / '20261210_120000_sample.md'
        transcript.write_text(transcript_text(['对于新课题我们缺少判断方向。' * 12, '导师提出应该先理解用户阻力。' * 12]))
        def reply(**kwargs):
            payload = json.loads(kwargs['messages'][1]['content'])
            self.assertTrue(kwargs['stream'])
            if 'paragraphs' in payload:
                ids = [row['id'] for row in payload['paragraphs'] if not row['blocked']]
                doc = {'chapters': [{'start_id': i, 'end_id': i, 'category': 'valuable',
                                    'title': f'新课题背景{i}', 'summary': '从方向困惑到用户阻力的讨论'} for i in ids]}
            else:
                ids = [row['slice_id'] for row in payload['slices']]
                doc = self.response(cards=[{**self.brain, 'slice_id': ids[-1], 'slice_ids': ids}],
                                    grades=[grade(i, actionable=False, insightful=True) for i in ids],
                                    proposals=[{**self.proposal, 'slice_ids': ids}])
            return Stream(json.dumps(doc))
        progress = {}
        def write(path, data, **kwargs):
            path.write_bytes(data)
        with patch.object(routing, 'open_client') as client:
            client.return_value.__enter__.return_value.chat.completions.create.side_effect = reply
            routing.process_text(self.root, memory, transcript, progress, lambda: None, write)
        plan = progress['routing_plan']
        pending = routing.pending_dispatches(self.root, transcript, plan)
        store.save_recording(self.path, plan['recording'], plan['slices'], dispatches=pending,
                             persona_proposals=plan['new_focus_proposals'])
        card, = store.list_dispatches(self.path)
        self.assertGreaterEqual(len(json.loads(card['slice_ids_json'])), 2)
        self.assertEqual(card['thread_kind'], 'brainstorm')
        self.assertIsNone(store.claim_dispatch(self.path, True))
        with store.database(self.path) as db:
            self.assertEqual(db.execute('SELECT count(*) FROM persona_proposals').fetchone()[0], 1)
        self.assertEqual(routing.read_task_list(self.root), ['穿戴交互研究'])

    def test_reanalysis_preserves_sources_usage_sessions_and_replaces_only_pending(self):
        self.save(self.validate(self.response(cards=[task([self.ids[6]])], proposals=[])))
        old, = store.list_dispatches(self.path)
        store.update_dispatch_status(self.path, old['id'], '已完成', session_id='existing-thread', result_summary='已有成果')
        store.record_absorption(self.path, self.ids[6], 'Codex', '已有成果', lambda _: True)
        store.create_dispatch(self.path, self.ids[1], 'Codex', '自动分派', task_prompt='旧待办')
        original = self.path.read_bytes()
        with store.database(self.path) as db:
            ledger_before = list(map(tuple, db.execute('SELECT * FROM usage_ledger')))
        def respond(client, provider, model, payload, **kwargs):
            self.assertIn('安全的完整原话', payload)
            self.assertNotIn('未经更改的完整原话', payload)
            return kwargs['validator'](json.dumps(self.response(cards=[self.brain, task([self.ids[6]])])))
        with patch.object(routing, 'open_client'), patch.object(routing, 'ask_cloud', side_effect=respond):
            for _ in range(2):
                plan = routing.reanalyze_recording(self.root, 'recording')
                self.assertEqual(len(plan['merged_dispatches']), 1)
        self.assertNotEqual(self.path.read_bytes(), original)
        rows = store.list_dispatches(self.path)
        self.assertEqual(len([r for r in rows if r['status'] == '待派发']), 1)
        self.assertEqual(store.get_dispatch(self.path, old['id'])['session_id'], 'existing-thread')
        with store.database(self.path) as db:
            self.assertEqual(list(map(tuple, db.execute('SELECT * FROM usage_ledger'))), ledger_before)
            self.assertEqual(dict(db.execute('SELECT * FROM recordings').fetchone()), self.recording)
            self.assertEqual(db.execute('SELECT count(*) FROM persona_proposals').fetchone()[0], 1)
            self.assertEqual(db.execute('PRAGMA foreign_key_check').fetchall(), [])
        self.assertIsNone(store.claim_dispatch(self.path, True))

    def test_reanalysis_rejects_concurrent_change_or_running_task_and_rolls_back(self):
        self.save(self.validate(self.response()))
        with store.database(self.path) as db:
            original = list(map(dict, db.execute('SELECT * FROM slices ORDER BY id')))
        with store.database(self.path) as db, db:
            db.execute("UPDATE slices SET summary='内容已改' WHERE id=?", (self.ids[0],))
        before = store.list_dispatches(self.path)
        result = self.validate(self.response())
        with self.assertRaisesRegex(ValueError, '已变化'):
            store.replace_recording_analysis(self.path, 'recording', original, result['slice_grades'], {}, [])
        self.assertEqual(store.list_dispatches(self.path), before)
        store.update_dispatch_status(self.path, before[0]['id'], '执行中')
        with patch.object(routing, 'open_client') as client, self.assertRaisesRegex(routing.ProcessingError, '执行中'):
            routing.reanalyze_recording(self.root, 'recording')
        client.assert_not_called()

    def test_additive_migration_keeps_legacy_status_check_and_delete_cleans_proposals(self):
        self.save(self.validate(self.response()))
        with store.database(self.path) as db:
            schema = db.execute("SELECT sql FROM sqlite_master WHERE name='slice_dispatches'").fetchone()[0]
            saved = list(map(tuple, db.execute('SELECT id,session_id,status FROM slice_dispatches')))
        store.initialize(self.path)
        store.initialize(self.path)
        with store.database(self.path) as db:
            self.assertEqual(schema, db.execute("SELECT sql FROM sqlite_master WHERE name='slice_dispatches'").fetchone()[0])
            self.assertEqual(saved, list(map(tuple, db.execute('SELECT id,session_id,status FROM slice_dispatches'))))
        self.assertTrue(store.delete_recording(self.path, 'recording'))
        with store.database(self.path) as db:
            self.assertEqual(db.execute('SELECT count(*) FROM persona_proposals').fetchone()[0], 0)
            self.assertEqual(db.execute('PRAGMA foreign_key_check').fetchall(), [])


if __name__ == '__main__':
    unittest.main()
