import json
import errno
import unittest
from datetime import datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import Mock, patch

import 记忆分流 as routing
import 语音记忆底座 as watcher
from ring_hub_store import DB_NAME, initialize
from test_consolidation import grade, task
from test_dispatch_routing import Stream, transcript_text


class LongAudioTest(unittest.TestCase):
    def test_original_private_paragraphs_and_api_key_never_enter_stream_payload(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            memory = root / 'memory'
            for folder in routing.DIRECTORIES.values():
                (memory / folder).mkdir(parents=True)
            (root / 'API配置.txt').write_text('API_KEY=sample-key\n')
            (root / '本地隐私拦截词.txt').write_text('私密词\n')
            routing.save_task_list(root, ['编写原型方案'])
            transcript = root / '20261209_120000_sample.md'
            transcript.write_text(transcript_text(['请编写原型方案。', 'sample-key', '139 1234 5678', '私密词', '今天先出草案。']))
            payloads = []
            def reply(**kwargs):
                payloads.append(kwargs['messages'][1]['content'])
                data = json.loads(payloads[-1])
                if 'paragraphs' in data:
                    ids = [item['id'] for item in data['paragraphs'] if not item['blocked']]
                    content = {'chapters': [{'start_id': min(ids), 'end_id': max(ids), 'category':'valuable', 'title':'原型方案'}]}
                else:
                    ids = [item['slice_id'] for item in data['slices']]
                    content = {'slice_grades':[grade(identifier) for identifier in ids], 'merged_dispatches':[task(ids)]}
                return Stream(json.dumps(content))
            progress = {}
            with patch.object(routing, 'open_client') as client:
                client.return_value.__enter__.return_value.chat.completions.create.side_effect = reply
                routing.process_text(root, memory, transcript, progress, lambda: None, watcher.atomic_write)
            for secret in ('sample-key', '139 1234 5678', '私密词'):
                self.assertNotIn(secret, ''.join(payloads))
            private = [item for item in progress['routing_plan']['slices'] if item['category'] == '隐私隔离']
            self.assertEqual(len(private), 3)
            self.assertTrue(all(item['in_mcp'] == 0 for item in private))

    def test_segment_transcription_options_and_throttled_progress(self):
        model = Mock()
        segments = [SimpleNamespace(start=i * 5, end=(i+1)*5, text='测试语音。') for i in range(3)]
        model.transcribe.return_value = (iter(segments), SimpleNamespace(duration=15))
        notes=[]
        with patch.object(watcher.time, 'monotonic', side_effect=[1,2,3,4,5,6]):
            document, timings, duration = watcher.transcribe(model, Path('sample.wav'), datetime(2026,12,9), on_progress=notes.append)
        settings=model.transcribe.call_args.kwargs
        self.assertFalse(settings['word_timestamps'])
        self.assertEqual((settings['beam_size'],settings['best_of'],settings['condition_on_previous_text']),(1,1,False))
        self.assertTrue(notes)
        self.assertIn('本地转写',notes[0])
        self.assertIn('00:00:15',notes[0])
        self.assertEqual(len(timings),3)
        self.assertIn('测试语音',document.decode())

    def test_large_grade_windows_and_final_pass_preserve_other_and_superseded(self):
        with TemporaryDirectory() as temp:
            root=Path(temp)
            (root/'API配置.txt').write_text('API_KEY=sample-key\n')
            (root/'本地隐私拦截词.txt').write_text('私密词\n')
            routing.save_task_list(root,['原型任务'])
            slices=[routing.slice_entry('recording',str(i),'valuable','设计原型','设计原型任务','安全原文','#设计','中',
                     f'00:{i:02d}:00.000',f'00:{i:02d}:05.000','test.wav',[]) for i in range(41)]
            payloads=[]
            def respond(client,provider,model,payload,**kwargs):
                data=json.loads(payload);payloads.append(data)
                ids=[row['slice_id'] for row in data['slices']]
                grades=[grade(identifier) for identifier in ids]
                if len(ids)==20:
                    grades[0]['owner']='other'
                    grades[1]['disposition']='superseded'
                content=json.dumps({'slice_grades':grades,'merged_dispatches':[task(ids)]})
                return kwargs['validator'](content)
            with patch.object(routing,'open_client'),patch.object(routing,'ask_cloud',side_effect=respond):
                result=routing.consolidate_recording_plan(root,slices,{},'sample-key','bailian','',{},lambda:None,words=['私密词'])
            self.assertEqual([len(data['slices']) for data in payloads],[20,20,1,41])
            self.assertEqual(result['merged_dispatches'],[])
            grades={g['slice_id']:g for g in result['slice_grades']}
            self.assertEqual(grades['recording-0']['importance'],'低')
            self.assertEqual(grades['recording-1']['skip_reason'],'已由后文更新·不重复派单')

    def test_retry_and_archive_on_a_filesystem_without_hardlinks(self):
        with patch('platform_compat.os.link', side_effect=OSError(errno.EXDEV, 'cross-device')):
            self.test_retry_uses_existing_transcript_without_transcribing()

    def test_retry_uses_existing_transcript_without_transcribing(self):
        import hashlib
        with TemporaryDirectory() as temp:
            root=Path(temp); memory=root/'memory';data=root/'.底座数据';archive=root/'archive'
            for folder in (memory/routing.RAW_DIRECTORY,data,archive):folder.mkdir(parents=True)
            initialize(root/DB_NAME)
            source=root/'audio.mp3';source.write_bytes(b'audio-test')
            signature=watcher.file_signature(source)
            transcript=memory/routing.RAW_DIRECTORY/'20261209_120000_test.md'
            content=transcript_text(['请整理任务。']).encode();transcript.write_bytes(content)
            receipt=data/(hashlib.sha256(source.name.encode()).hexdigest()+'.json')
            receipt.write_text(json.dumps(dict(signature=signature,transcript=transcript.name,digest=hashlib.sha256(content).hexdigest(),archive='audio.mp3')))
            recording=dict(id='demo',filename=source.name,recorded_at='2026-12-09',duration_sec=1,summary='测试摘要',full_transcript='请整理任务。')
            def process(root,memory,transcript,progress,save,write,**kwargs):
                kwargs['on_progress']('正在划分话题章节（1/1）…')
                progress['routing_plan']={'recording':recording,'slices':[],'merged_dispatches':[]}
                return '测试处理完成。'
            (root/'API配置.txt').write_text('AUTO_DISPATCH=false\n')
            with patch.multiple(watcher,ROOT=root,MEMORY=memory,DATA=data,ARCHIVE=archive),patch.object(watcher,'transcribe') as transcribe,patch.object(watcher,'process_text',side_effect=process),patch.object(watcher,'report_web_job') as report:
                watcher.process_recording(None,source,signature)
            transcribe.assert_not_called()
            self.assertTrue((archive/'audio.mp3').is_file())
            self.assertEqual(transcript.read_bytes(),content)
            self.assertTrue(any(call.kwargs.get('message')=='正在划分话题章节（1/1）…' for call in report.call_args_list))


if __name__=='__main__':
    unittest.main()
