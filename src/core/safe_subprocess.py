"""
Crash-Proof, Hang-Proof Subprocess Runner & Single-Instance Process Mutex.
Guarantees zero zombie FFmpeg / yt-dlp child processes and prevents duplicate daemon collisions.
"""
import os
import sys
import time
import logging
import subprocess
from pathlib import Path
from typing import List, Optional, Dict

logger = logging.getLogger("safe_subprocess")


def kill_process_tree(pid: int) -> None:
    """Forcibly terminates a process and all descendant child processes (Windows & POSIX)."""
    if not pid or pid <= 0:
        return
    try:
        if sys.platform == "win32":
            subprocess.run(
                ["taskkill", "/F", "/T", "/PID", str(pid)],
                capture_output=True,
                timeout=10,
            )
        else:
            import signal
            try:
                pgid = os.getpgid(pid)
                os.killpg(pgid, signal.SIGKILL)
            except Exception:
                os.kill(pid, signal.SIGKILL)
    except Exception as exc:
        logger.debug("[SAFE_SUBPROC] kill_process_tree note for pid %s: %s", pid, exc)


def run_safe(
    cmd: List[str],
    timeout_sec: float = 120.0,
    cwd: Optional[str] = None,
    env: Optional[Dict[str, str]] = None,
    raise_on_timeout: bool = False,
) -> subprocess.CompletedProcess:
    """
    Runs an external binary (ffmpeg, ffprobe, yt-dlp, curl) in an isolated process group
    with hard wall-clock timeout and full tree teardown if it hangs.
    Always decodes output with errors='replace' to avoid UTF-8 decode crashes.
    """
    popen_kwargs: Dict[str, object] = {
        "cwd": cwd,
        "env": env,
        "stdout": subprocess.PIPE,
        "stderr": subprocess.PIPE,
        "text": True,
        "encoding": "utf-8",
        "errors": "replace",
    }
    if sys.platform == "win32":
        popen_kwargs["creationflags"] = getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0)
    else:
        popen_kwargs["start_new_session"] = True

    proc = subprocess.Popen(cmd, **popen_kwargs)
    try:
        stdout, stderr = proc.communicate(timeout=timeout_sec)
        return subprocess.CompletedProcess(
            args=cmd,
            returncode=proc.returncode,
            stdout=stdout or "",
            stderr=stderr or "",
        )
    except subprocess.TimeoutExpired:
        logger.warning(
            "[SAFE_SUBPROC] Timeout after %.1fs on '%s'. Killing entire process tree (PID=%s)...",
            timeout_sec,
            " ".join(str(x) for x in cmd[:4]),
            proc.pid,
        )
        kill_process_tree(proc.pid)
        try:
            stdout, stderr = proc.communicate(timeout=5)
        except Exception:
            stdout, stderr = "", f"Timed out after {timeout_sec}s"
        if raise_on_timeout:
            raise subprocess.TimeoutExpired(cmd=cmd, timeout=timeout_sec, output=stdout, stderr=stderr)
        return subprocess.CompletedProcess(
            args=cmd,
            returncode=-1,
            stdout=stdout or "",
            stderr=(stderr or "") + f"\n[SAFE_SUBPROC] Killed process tree after {timeout_sec}s timeout.",
        )
    except Exception:
        kill_process_tree(proc.pid)
        raise


def resolve_binary(name: str, explicit_fallback: Optional[str] = None) -> str:
    """Cross-platform binary resolution across PATH and active Python Scripts directory."""
    import shutil
    found = shutil.which(name)
    if found:
        return found
    py_dir = Path(sys.executable).resolve().parent
    candidates = [
        py_dir / name,
        py_dir / f"{name}.exe",
        py_dir / "Scripts" / name,
        py_dir / "Scripts" / f"{name}.exe",
        Path(f"/usr/local/bin/{name}"),
        Path(f"/usr/bin/{name}"),
    ]
    if explicit_fallback:
        candidates.append(Path(explicit_fallback))
    for cand in candidates:
        if cand.exists() and cand.is_file():
            return str(cand)
    return name


class ProcessMutex:
    """
    Single-instance file lock preventing duplicate feeder/supervisor processes
    from racing on the same machine. Stale locks from dead PIDs are automatically recovered.
    """

    def __init__(self, lock_path: Path):
        self.lock_path = Path(lock_path)
        self._fp = None
        self.acquired = False

    def acquire(self) -> bool:
        self.lock_path.parent.mkdir(parents=True, exist_ok=True)
        # Attempt OS non-blocking lock first
        fp = open(self.lock_path, "a+", encoding="utf-8")
        try:
            if sys.platform == "win32":
                import msvcrt
                fp.seek(0)
                msvcrt.locking(fp.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                fcntl.flock(fp.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except Exception:
            fp.close()
            return False

        fp.seek(0)
        fp.truncate()
        fp.write(f"{os.getpid()}\n{time.time()}\n")
        fp.flush()
        self._fp = fp
        self.acquired = True
        return True

    def release(self) -> None:
        if not self._fp:
            return
        try:
            if sys.platform == "win32":
                import msvcrt
                self._fp.seek(0)
                msvcrt.locking(self._fp.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                import fcntl
                fcntl.flock(self._fp.fileno(), fcntl.LOCK_UN)
        except Exception:
            pass
        try:
            self._fp.close()
        except Exception:
            pass
        self._fp = None
        self.acquired = False
        try:
            self.lock_path.unlink(missing_ok=True)
        except Exception:
            pass

    def __enter__(self):
        if not self.acquire():
            raise RuntimeError(f"Another instance already holds lock: {self.lock_path}")
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.release()
