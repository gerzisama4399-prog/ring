"""Portable first-run initialization; never overwrite local personal configuration."""
import argparse
import json
import os
import shutil
import sys
from pathlib import Path


def initialize_workspace(root, python=None):
    root = Path(root).resolve()
    for name in ('API配置', '我的任务清单', '本地隐私拦截词'):
        destination = root / (name + '.txt')
        if not destination.exists():
            with destination.open('xb') as output:
                os.chmod(destination, 0o600)
                output.write((root / (name + '.example.txt')).read_bytes())
    for name in ('1_待处理录音', '2_已处理归档', '3_个人记忆库', '4_AI任务产出', '.底座数据'):
        (root / name).mkdir(exist_ok=True)
    directory = root / '.codex'
    if directory.is_symlink() or (directory / 'config.toml').is_symlink():
        raise ValueError('请移除项目 Codex 配置的符号链接后重试。')
    directory.mkdir(exist_ok=True)
    path = directory / 'config.toml'
    content = ('[mcp_servers.ring_hub]\ncommand = ' + json.dumps(str(Path(python or sys.executable).absolute()), ensure_ascii=False)
               + '\nargs = ' + json.dumps(['-B', str(root / 'mcp_server.py')], ensure_ascii=False)
               + '\ncwd = ' + json.dumps(str(root), ensure_ascii=False) + '\nstartup_timeout_sec = 20\n')
    if path.exists() and path.read_text() != content:
        backup = root / '.底座数据' / 'config-before-bootstrap.toml'
        if not backup.exists():
            shutil.copy2(path, backup)
            backup.chmod(0o600)
    path.write_text(content, encoding='utf-8')
    path.chmod(0o600)


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--root', type=Path, default=Path(__file__).resolve().parent)
    args = parser.parse_args()
    initialize_workspace(args.root)
