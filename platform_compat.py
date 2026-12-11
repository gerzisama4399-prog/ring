"""Small standard-library-only OS primitives shared by both desktop platforms."""
import errno
import os
import shutil
import signal
import subprocess
import tempfile
import time
from pathlib import Path

WINDOWS = os.name == 'nt'
if WINDOWS:
    import msvcrt as _locks
else:
    import fcntl as _locks

LOCK_SH, LOCK_EX, LOCK_NB, LOCK_UN = 1, 2, 4, 8


def flock(file, operation):
    fd = file if isinstance(file, int) else file.fileno()
    if not WINDOWS:
        return _locks.flock(fd, operation)
    position = os.lseek(fd, 0, os.SEEK_CUR)
    try:
        if os.fstat(fd).st_size == 0:
            os.write(fd, b' ')
        os.lseek(fd, 0, os.SEEK_SET)
        if operation & LOCK_UN:
            return _locks.locking(fd, _locks.LK_UNLCK, 1)
        mode = _locks.LK_NBLCK
        if operation & LOCK_SH:
            mode = getattr(_locks, 'LK_NBRLCK', mode)
        while True:
            try:
                return _locks.locking(fd, mode, 1)
            except OSError as error:
                if error.errno not in (errno.EACCES, errno.EAGAIN, errno.EDEADLK):
                    raise
                if operation & LOCK_NB:
                    raise BlockingIOError(errno.EAGAIN, 'File is locked') from error
                time.sleep(.05)
    finally:
        os.lseek(fd, position, os.SEEK_SET)


def process_group_options():
    return {'creationflags': getattr(subprocess, 'CREATE_NEW_PROCESS_GROUP', 0x200)} if WINDOWS else {'start_new_session': True}


def kill_process_tree(process):
    if process.poll() is not None:
        return
    if WINDOWS:
        try:
            subprocess.run(['taskkill', '/T', '/F', '/PID', str(process.pid)],
                           stdin=subprocess.DEVNULL, capture_output=True, timeout=5, check=True)
            return
        except (OSError, subprocess.SubprocessError):
            pass
    else:
        try:
            os.killpg(process.pid, signal.SIGKILL)
            return
        except ProcessLookupError:
            return
        except OSError:
            pass
    try:
        process.kill()
    except ProcessLookupError:
        pass


def publish_new(source, target):
    """Publish without clobbering an existing file; copy fallback stays on target volume."""
    source, target = Path(source), Path(target)
    try:
        os.link(source, target, follow_symlinks=False)
        return
    except FileExistsError:
        raise
    except OSError as error:
        if error.errno not in (errno.EXDEV, errno.EPERM, errno.EACCES, errno.ENOSYS, errno.ENOTSUP, errno.EINVAL):
            raise
    temporary = None
    reserved = None
    try:
        with tempfile.NamedTemporaryFile(dir=target.parent, delete=False) as file:
            temporary = Path(file.name)
            with source.open('rb') as input_file:
                shutil.copyfileobj(input_file, file)
            file.flush()
            os.fsync(file.fileno())
        # An exclusive zero-length reservation prevents concurrent writers from taking this name.
        fd = os.open(target, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        try:
            reserved = os.fstat(fd)
        finally:
            os.close(fd)
        os.replace(temporary, target)
        reserved = None
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)
        if reserved is not None and target.exists():
            current = target.stat()
            if (current.st_dev, current.st_ino) == (reserved.st_dev, reserved.st_ino):
                target.unlink()


def atomic_bytes(path, content, *, replace=True):
    path = Path(path)
    temporary = None
    try:
        with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as file:
            temporary = Path(file.name)
            file.write(content)
            file.flush()
            os.fsync(file.fileno())
        if replace:
            os.replace(temporary, path)
        else:
            publish_new(temporary, path)
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)


def files_match(left, right):
    """Verify a copied archive before removing its unchanged source."""
    import hashlib
    left, right = Path(left), Path(right)
    if left.is_symlink() or right.is_symlink():
        return False
    def digest(path):
        before = path.stat()
        with path.open('rb') as file:
            value = hashlib.file_digest(file, 'sha256').digest()
        after = path.stat()
        return value, (before.st_ino, before.st_size, before.st_mtime_ns) == (after.st_ino, after.st_size, after.st_mtime_ns)
    a, stable_a = digest(left)
    b, stable_b = digest(right)
    return stable_a and stable_b and a == b


def command_argv(command):
    """Run npm's Windows CLI through Node when available, without an extra shell."""
    command = list(command)
    if not WINDOWS or Path(command[0]).suffix.lower() not in ('.cmd', '.bat'):
        return command
    executable = Path(command[0])
    entry = executable.parent / 'node_modules' / '@openai' / 'codex' / 'bin' / 'codex.js'
    node = executable.parent / 'node.exe'
    node_path = str(node) if node.is_file() else shutil.which('node')
    if entry.is_file() and node_path:
        return [node_path, str(entry), *command[1:]]
    return [os.environ.get('COMSPEC', 'cmd.exe'), '/d', '/s', '/c', subprocess.list2cmdline(command)]
