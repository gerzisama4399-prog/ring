"""The local Codex App Server transport and macOS desktop launcher."""

import fcntl
import json
import os
import plistlib
import select
import signal
import subprocess
import sys
import tempfile
import time
from collections import deque
from contextlib import contextmanager
from pathlib import Path


class AppServerError(Exception):
    pass


class AppServer:
    def __init__(self, process, check_cancelled=None):
        self.process = process
        self.buffer = bytearray()
        self.notifications = deque()
        self.request_id = 0
        self.check_cancelled = check_cancelled

    def send(self, message):
        pending = memoryview(json.dumps(message, ensure_ascii=False).encode() + b"\n")
        while pending:
            pending = pending[self.process.stdin.write(pending):]

    def _read(self, deadline):
        while True:
            if self.check_cancelled:
                self.check_cancelled()
            newline = self.buffer.find(b"\n")
            if newline >= 0:
                line = self.buffer[:newline]
                del self.buffer[:newline + 1]
                try:
                    message = json.loads(line)
                except ValueError:
                    continue
                if isinstance(message, dict):
                    return message
                continue
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise AppServerError("等待 Codex App Server 响应超时。")
            if not select.select([self.process.stdout], [], [], min(remaining, 0.25))[0]:
                continue
            chunk = os.read(self.process.stdout.fileno(), 65536)
            if not chunk:
                raise AppServerError(f"Codex App Server 提前退出（退出码 {self.process.poll()}）。")
            self.buffer.extend(chunk)

    def _receive(self, deadline):
        while True:
            message = self._read(deadline)
            if "method" in message and "id" in message:
                self.send({"id": message["id"], "error": {"code": -32601, "message": "Interactive requests are disabled."}})
                continue
            return message

    def call(self, method, params, *, timeout=20):
        self.request_id += 1
        request_id = self.request_id
        self.send({"id": request_id, "method": method, "params": params})
        deadline = time.monotonic() + timeout
        while True:
            message = self._receive(deadline)
            if message.get("id") == request_id:
                if "error" in message:
                    cause = message["error"].get("message", "请求失败。")
                    raise AppServerError(f"Codex {method}：{cause}")
                return message["result"]
            if message.get("method") in {"item/started", "item/completed", "turn/completed"}:
                self.notifications.append(message)

    def events(self, deadline):
        while self.notifications:
            yield self.notifications.popleft()
        while True:
            yield self._receive(deadline)


@contextmanager
def app_server(executable, root, env, settings, *, check_cancelled=None):
    with tempfile.TemporaryFile() as stderr, subprocess.Popen(
        [executable, "app-server", "--listen", "stdio://", *settings], cwd=root, env=env,
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=stderr, bufsize=0, start_new_session=True,
    ) as process:
        server = AppServer(process, check_cancelled)
        try:
            server.call("initialize", {"clientInfo": {"name": "ring-hub-dispatch", "version": "1.0"},
                                       "capabilities": {"experimentalApi": True}})
            server.send({"method": "initialized"})
            yield server
        except BaseException:
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            raise
        finally:
            try:
                process.stdin.close()
            except BrokenPipeError:
                pass
            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                try:
                    os.killpg(process.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                process.wait()


def desktop_bundle():
    for parent in (Path("/Applications"), Path.home() / "Applications"):
        for app in parent.glob("*.app"):
            try:
                with (app / "Contents" / "Info.plist").open("rb") as file:
                    info = plistlib.load(file)
                schemes = {scheme for entry in info.get("CFBundleURLTypes", [])
                           for scheme in entry.get("CFBundleURLSchemes", [])}
                executable = app / "Contents" / "MacOS" / info.get("CFBundleExecutable", "")
                if info.get("CFBundleIdentifier") == "com.openai.codex" and "codex" in schemes and executable.is_file():
                    return app
            except (OSError, ValueError, plistlib.InvalidFileException):
                continue
    return None


def open_desktop(app, thread_url):
    subprocess.run(["/usr/bin/open", "-a", str(app), thread_url], stdin=subprocess.DEVNULL,
                   capture_output=True, timeout=8, check=True)


def handoff_state(lock):
    lock.seek(0)
    try:
        return json.load(lock)
    except ValueError:
        return {}


def set_handoff(lock, surface, *, promotion=None):
    lock.seek(0)
    lock.truncate()
    json.dump({"surface": surface, "at": time.time(), "promotion": promotion}, lock)
    lock.flush()


def run_terminal(lock_path, command):
    with Path(lock_path).open("a+", encoding="utf-8") as lock:
        deadline = time.monotonic() + 5
        while True:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                if time.monotonic() >= deadline:
                    print("此派单已有会话正在打开或运行。", file=sys.stderr)
                    return 1
                time.sleep(0.1)
        if handoff_state(lock).get("surface") == "desktop":
            print("请先关闭客户端中的会话，再从指环终端切换到系统终端。", file=sys.stderr)
            return 1
        set_handoff(lock, "terminal")
        try:
            return subprocess.call(command)
        finally:
            set_handoff(lock, None)


if __name__ == "__main__":
    raise SystemExit(run_terminal(sys.argv[1], sys.argv[2:]))
