"""Repair only dispatch-linked, inactive local sessions; never start a model turn."""
import argparse
import hashlib
import json
import os
import sqlite3
from datetime import datetime
from pathlib import Path
from codex_desktop import app_server
from dispatcher import _codex_executable, _cli_env, repair_dispatch_session
from ring_hub_store import database


def repair(root):
    home=Path(os.environ.get('CODEX_HOME',Path.home()/'.codex')).expanduser().resolve()
    directory=root/'.底座数据'/'会话修复备份'/datetime.now().strftime('%Y%m%d-%H%M%S')
    directory.mkdir(parents=True,mode=0o700)
    with database(root/'ring_hub.db',readonly=True) as db:
        targets=[dict(row) for row in db.execute("SELECT * FROM slice_dispatches WHERE target_ai='Codex' AND session_id!=''")]
    if any(t['status']=='执行中' for t in targets):
        raise ValueError('请先等待后台派单结束，再修复历史会话。')
    with sqlite3.connect('file:'+str(home/'state_5.sqlite')+'?mode=ro',uri=True) as db:
        for task in targets:
            row=db.execute('SELECT rollout_path FROM threads WHERE id=?',(task['session_id'],)).fetchone()
            if not row: raise ValueError('找不到派单关联的会话。')
            path=Path(row[0]);assert path.resolve().is_relative_to(home/'sessions') and not path.is_symlink()
            backup=directory/(task['session_id']+'.jsonl');backup.write_bytes(path.read_bytes());backup.chmod(0o600)
    for task in targets:
        repair_dispatch_session(root,task)
    # No temporary named permission configuration in this independent loader.
    settings=['--disable','plugins','--disable','apps','--disable','hooks']
    models=[]
    with app_server(_codex_executable(),root,_cli_env(),settings) as server:
        for task in targets:
            result=server.call('thread/resume',{'threadId':task['session_id'],'deferGoalContinuation':True})
            assert result['model'] and not (result.get('activePermissionProfile') or {}).get('id','').startswith('ring')
            models.append(result['model'])
    report={'repaired_count':len(targets),'models_available':models,'backup':str(directory),'tasks_restarted':0}
    (root/'.底座数据'/'会话原生沙箱修复.json').write_text(json.dumps(report,ensure_ascii=False,indent=2))
    return report


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--apply',action='store_true',required=True)
    parser.parse_args()
    print(json.dumps(repair(Path(__file__).resolve().parent),ensure_ascii=False))
