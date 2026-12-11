"""Fail closed on staged secrets, personal identifiers or runtime data; print paths only."""
import os
import pwd
import re
import subprocess
from pathlib import Path


def audit():
    names=subprocess.check_output(['git','diff','--cached','--name-only','--diff-filter=ACMR','-z']).decode().split('\0')
    forbidden=[pwd.getpwuid(os.getuid()).pw_name]
    config=Path('.底座数据/分发配置.json')
    if config.exists():
        import json
        identity=json.loads(config.read_text()).get('user_identity','')
        forbidden.extend(re.findall(r'我叫\s*([\u4e00-\u9fff]{2,4})',identity))
    api=Path('API配置.txt')
    if api.exists():
        forbidden.extend(re.findall(r'^API_KEY\s*=\s*[\"\']?([^\s\"\']+)',api.read_text(),re.M))
    bad=[]
    for name in filter(None,names):
        content=subprocess.check_output(['git','show',':'+name])
        if re.search(r'\.(mp3|wav|m4a|db|sqlite|jsonl)(?:$|[-.])',name,re.I):bad.append((name,'runtime data'))
        if re.search(rb'sk\x2d[A-Za-z0-9_-]{16,}',content):bad.append((name,'key-like token'))
        for value in forbidden:
            if len(value)>1 and value.encode() in content:bad.append((name,'local identity or configured secret'))
    if bad:
        for name,reason in bad:print(name,reason)
        raise SystemExit('Staged privacy audit failed; nothing was committed.')
    print('Staged privacy audit passed:',len(list(filter(None,names))),'files; zero detected secrets, local identities or runtime data.')


if __name__=='__main__':audit()
