import errno
import io
import json
import os
import subprocess
import tempfile
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

import platform_compat as compat
import dispatcher
import codex_desktop as desktop
from bootstrap import select_python


class PlatformCompatTest(unittest.TestCase):
    def test_windows_lock_retries_and_restores_cursor(self):
        locks=SimpleNamespace(LK_NBLCK=2,LK_UNLCK=0,locking=Mock(side_effect=[PermissionError(errno.EACCES,'busy'),None]))
        with tempfile.TemporaryFile('w+b') as file, patch.object(compat,'WINDOWS',True), patch.object(compat,'_locks',locks), patch.object(compat.time,'sleep'):
            compat.flock(file,compat.LOCK_EX)
            self.assertEqual(locks.locking.call_count,2)
            self.assertEqual(file.tell(),0)
            self.assertGreater(os.fstat(file.fileno()).st_size,0)
        locks.locking.side_effect=PermissionError(errno.EACCES,'busy')
        with tempfile.TemporaryFile('w+b') as file, patch.object(compat,'WINDOWS',True), patch.object(compat,'_locks',locks):
            with self.assertRaises(BlockingIOError):compat.flock(file,compat.LOCK_EX|compat.LOCK_NB)

    def test_lock_unlock_targets_fixed_byte(self):
        def locking(fd,mode,length):
            self.assertEqual(os.lseek(fd,0,os.SEEK_CUR),0)
            self.assertEqual(length,1)
        locks=SimpleNamespace(LK_NBLCK=2,LK_UNLCK=0,locking=Mock(side_effect=locking))
        with tempfile.TemporaryFile('w+b') as file, patch.object(compat,'WINDOWS',True), patch.object(compat,'_locks',locks):
            file.write(b'abcdef');file.flush();file.seek(4)
            compat.flock(file,compat.LOCK_EX);compat.flock(file,compat.LOCK_UN)
            self.assertEqual(file.tell(),4)

    def test_atomic_write_closes_handle_before_publication(self):
        original=compat.tempfile.NamedTemporaryFile
        handles=[]
        def temporary(*args,**kwargs):
            file=original(*args,**kwargs);handles.append(file);return file
        replace=os.replace
        def checked(source,target):
            self.assertTrue(all(file.closed for file in handles))
            return replace(source,target)
        with tempfile.TemporaryDirectory() as directory, patch.object(compat.tempfile,'NamedTemporaryFile',side_effect=temporary),patch.object(compat.os,'replace',side_effect=checked):
            path=Path(directory)/'safe.txt';compat.atomic_bytes(path,b'complete')
            self.assertEqual(path.read_bytes(),b'complete')

    def test_copy_fallback_is_complete_and_never_overwrites(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory);source=root/'source';target=root/'target';source.write_bytes(b'large data'*500)
            with patch.object(compat.os,'link',side_effect=OSError(errno.EXDEV,'cross-device')):
                compat.publish_new(source,target)
                self.assertEqual(source.read_bytes(),target.read_bytes())
                self.assertTrue(compat.files_match(source,target))
                with self.assertRaises(FileExistsError):compat.publish_new(source,target)
            self.assertEqual(len(list(root.iterdir())),2)

    def test_windows_process_group_and_tree_kill_fallback(self):
        process=Mock(pid=4321);process.poll.return_value=None
        with patch.object(compat,'WINDOWS',True),patch.object(compat.subprocess,'run',side_effect=OSError) as run:
            self.assertIn('creationflags',compat.process_group_options())
            compat.kill_process_tree(process)
            self.assertEqual(run.call_args.args[0],['taskkill','/T','/F','/PID','4321'])
            process.kill.assert_called_once()

    def test_windows_environment_preserves_system_keys_case_insensitively(self):
        env={'SystemRoot':'system','WINDIR':'windows','ComSpec':'cmd','PATH':'path','PATHEXT':'.EXE;.CMD',
             'APPDATA':'roaming','LOCALAPPDATA':'local','USERPROFILE':'user','TEMP':'temp','TMP':'tmp',
             'HOMEDRIVE':'drive','HOMEPATH':'home','PROGRAMFILES':'programs','PRIVATE_APP_SECRET':'omit'}
        with patch.object(compat,'WINDOWS',True),patch.dict(os.environ,env,clear=True):
            result=dispatcher._cli_env()
            self.assertNotIn('PRIVATE_APP_SECRET',result)
            self.assertTrue(set(env)-{'PRIVATE_APP_SECRET'} <= set(result))

    def test_windows_virtualenv_and_npm_cli(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory);python=root/'.venv/Scripts/python.exe';python.parent.mkdir(parents=True);python.touch()
            self.assertEqual(select_python(root,windows=True),python)
            entry=root/'node_modules/@openai/codex/bin/codex.js';entry.parent.mkdir(parents=True);entry.touch()
            node=root/'node.exe';node.touch()
            with patch.object(compat,'WINDOWS',True):
                self.assertEqual(compat.command_argv([str(root/'codex.cmd'),'app-server']),[str(node),str(entry),'app-server'])

    def test_queue_reader_parses_partial_lines_and_eof(self):
        class Chunks:
            def __init__(self):self.parts=iter([b'{"id":',b'1,"result":{"ok":true}}\n',b''])
            def read(self,n):return next(self.parts,b'')
        process=SimpleNamespace(stdout=Chunks(),stdin=io.BytesIO(),poll=lambda:0)
        server=desktop.AppServer(process)
        self.assertEqual(server.call('test',{}),{'ok':True})
        with self.assertRaises(desktop.AppServerError):server._read(time.monotonic()+1)
        server.reader.join(1)

    def test_queue_reader_supports_timeout_and_cancel(self):
        from threading import Event
        release=Event()
        process=SimpleNamespace(stdout=SimpleNamespace(read=lambda _: (release.wait(2) and b'') or b''),poll=lambda:None)
        server=desktop.AppServer(process)
        try:
            with self.assertRaises(desktop.AppServerError):server._read(time.monotonic()+.02)
            server.check_cancelled=Mock(side_effect=RuntimeError('cancel'))
            with self.assertRaises(RuntimeError):server._read(time.monotonic()+1)
        finally:release.set();server.reader.join(1)

    def test_windows_protocol_uses_system_handler(self):
        with patch.object(compat,'WINDOWS',True),patch.object(desktop.os,'startfile',create=True) as open_url:
            desktop.open_desktop('windows-protocol','codex://threads/test')
            open_url.assert_called_once_with('codex://threads/test')

    def test_windows_terminal_uses_new_console_and_lock_wrapper(self):
        from contextlib import nullcontext
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory);lock=root/'lock'
            task={'id':1,'slice_id':'s','session_id':'session','use_web_search':False}
            with lock.open('a+') as file,patch.object(compat,'WINDOWS',True),patch.object(dispatcher,'_isolated_settings',return_value=[]),patch.object(dispatcher.subprocess,'Popen') as popen:
                result=dispatcher._open_terminal(root,task,root,'codex.exe',lock,file)
                self.assertTrue(result['window_opened'])
                self.assertIn('/k',popen.call_args.args[0])
                self.assertIn('creationflags',popen.call_args.kwargs)
                self.assertIn('codex_desktop.py',result['resume_command'])
                self.assertNotIn('cd --',result['resume_command'])


if __name__=='__main__':unittest.main()
