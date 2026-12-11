import tempfile
import unittest
from pathlib import Path
import dispatcher
from bootstrap import initialize_workspace
from ring_hub_store import database, initialize, save_recording, create_dispatch, complete_dispatch


class NativePermissionsTest(unittest.TestCase):
    def test_native_modes_have_no_named_binding(self):
        root = Path('/tmp/example-project')
        for kind, mode in [('brainstorm', 'read-only'), ('execution', 'workspace-write')]:
            settings = dispatcher._cli_settings(root, root/'4_AI任务产出/dispatch-1', 'safe', thread_kind=kind)
            self.assertIn('sandbox_mode="'+mode+'"', settings)
            self.assertFalse(any('permissions.' in value or 'default_permissions' in value for value in settings))

    def test_first_run_is_portable_and_preserves_personal_files(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for name in ('API配置','我的任务清单','本地隐私拦截词'):
                (root/(name+'.example.txt')).write_text('clean template\n')
            initialize_workspace(root)
            (root/'我的任务清单.txt').write_text('user confirmed focus')
            initialize_workspace(root)
            self.assertEqual((root/'我的任务清单.txt').read_text(),'user confirmed focus')
            text=(root/'.codex/config.toml').read_text()
            self.assertNotIn('[permissions.',text)
            self.assertIn(str(root/'mcp_server.py'),text)

    def test_receipt_rejects_outside_output_without_writing_ledger(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory);p=root/'ring_hub.db';initialize(p)
            save_recording(p,dict(id='r',filename='test.wav',recorded_at='now',duration_sec=1,summary='test',full_transcript='test'),
              [dict(id='s',recording_id='r',title='test',summary='test',content='test',category='高价值待建档',topic_tag='#test',importance='高',in_mcp=1,start_time='00:00:00',end_time='00:00:01')])
            ident=create_dispatch(p,'s','Codex','手动派发',status='执行中')
            outside=root/'source.txt';outside.write_text('must not accept')
            with self.assertRaises(ValueError):complete_dispatch(p,ident,'成果摘要内容足够具体。',str(outside),lambda *args:None)
            with database(p) as db:self.assertEqual(db.execute('SELECT COUNT(*) FROM usage_ledger').fetchone()[0],0)
