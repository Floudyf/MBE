"""Local host admission for real cluster resources shared across backend processes."""
from __future__ import annotations

import errno
import json
import os
import re
import signal
import subprocess
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import BinaryIO
from uuid import uuid4


COOLDOWN_SECONDS = 60
POLL_SECONDS = 0.25
HEARTBEAT_SECONDS = 2
RECOVERY_SECONDS = 15
_PROCESS_NAMES = {"go", "mbe-supervisor", "mbe-node", "mbe-management", "mbe-client"}


class ClusterWaitCancelled(Exception):
    """Cancelled before a real-cluster slot was granted."""


def try_file_lock(path: Path) -> BinaryIO | None:
    handle = path.open("a+b")
    try:
        if os.name == "nt":
            import msvcrt

            handle.seek(0)
            msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl

            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError as exc:
        handle.close()
        if exc.errno in {errno.EACCES, errno.EAGAIN, errno.EDEADLK}:
            return None
        raise
    return handle


def _coordination_root() -> Path:
    configured = os.environ.get("MBE_CLUSTER_COORDINATION_ROOT")
    return Path(configured).expanduser() if configured else Path.home() / ".mbe" / "cluster-coordination"


def _save_state(path: Path, state: dict) -> None:
    temporary = path.with_name(f".{path.name}.{uuid4().hex}.tmp")
    try:
        with temporary.open("x", encoding="utf-8") as handle:
            json.dump(state, handle, allow_nan=False)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)
    finally:
        temporary.unlink(missing_ok=True)


def _load_state(path: Path) -> dict:
    try:
        with path.open("rb") as handle:
            raw = handle.read(8193)
    except FileNotFoundError:
        return {}
    try:
        if len(raw) > 8192:
            raise ValueError("state exceeds maximum size")
        state = json.loads(raw)
        if state["active"] is True:
            if "run_dir" in state and not Path(state["run_dir"]).is_absolute():
                raise ValueError("invalid cluster run directory")
        elif state["active"] is not False or not all(
            type(state.get(key)) in {int, float} and 0 < state[key] < float("inf")
            for key in ("ended_at", "ended_monotonic")
        ):
            raise ValueError("invalid cluster cooldown timestamp")
        if "pending_recheck" in state and not Path(state["pending_recheck"]).is_absolute():
            raise ValueError("invalid abandoned cluster run directory")
    except (TypeError, KeyError, ValueError) as exc:
        raise RuntimeError("real-cluster coordination state is invalid") from exc
    return state


def _completed_state(path: Path, pending_recheck: str | None = None) -> dict:
    state = {"active": False, "ended_at": time.time(), "ended_monotonic": time.monotonic()}
    if pending_recheck is not None:
        state["pending_recheck"] = pending_recheck
    _save_state(path, state)
    return state


class ClusterLease:
    def __init__(self, state_path: Path, prior_state: dict):
        self._state_path = state_path
        self._prior_state = prior_state
        self._run_dir: Path | None = None
        self._started = False

    def mark_supervisor(self, run_dir: Path) -> None:
        self._run_dir = run_dir.resolve()
        _save_state(self._state_path, {"active": True, "run_dir": str(self._run_dir), "owner_pid": os.getpid()})
        self._started = True

    def supervisor_finished(self) -> None:
        self._run_dir = None

    def release(self) -> None:
        # An exception or failed exit during supervisor execution leaves the
        # recovery target durable even though the OS releases the lock.
        if self._run_dir is not None:
            return
        if self._started:
            _completed_state(self._state_path)
        elif self._prior_state:
            _save_state(self._state_path, self._prior_state)
        else:
            self._state_path.unlink(missing_ok=True)


def _runtime_processes(run_dir: Path) -> set[int]:
    directory = run_dir.as_posix().casefold() if os.name == "nt" else run_dir.as_posix()
    pattern = re.compile(r'(?:^|[\s"=\x00])' + re.escape(directory) + r'(?:$|[/\s"\x00])')
    if os.name == "nt":
        query = " or ".join(f"Name='{name}.exe'" for name in sorted(_PROCESS_NAMES))
        command = (
            f"$p=@(Get-CimInstance Win32_Process -Filter \"{query}\" "
            "-ErrorAction Stop | Select-Object ProcessId,CommandLine); "
            "ConvertTo-Json -InputObject $p -Compress"
        )
        output = subprocess.run(
            ["powershell.exe", "-NoLogo", "-NoProfile", "-NonInteractive", "-Command", command],
            capture_output=True, text=True, timeout=5, check=True,
        ).stdout
        return {
            row["ProcessId"] for row in json.loads(output) if row.get("CommandLine")
            and pattern.search(row["CommandLine"].replace("\\", "/").casefold())
        }
    if not Path("/proc/self").is_dir():
        raise RuntimeError("platform cannot verify abandoned real-cluster processes")
    processes = set()
    for candidate in Path("/proc").iterdir():
        if not candidate.name.isdecimal():
            continue
        try:
            arguments = (candidate / "cmdline").read_bytes().decode(errors="replace")
        except (FileNotFoundError, ProcessLookupError, PermissionError):
            continue
        executable = Path(arguments.partition("\x00")[0]).name.removesuffix(".exe")
        if executable in _PROCESS_NAMES and pattern.search(arguments):
            processes.add(int(candidate.name))
    return processes


def _recover_orphans(run_dir: Path) -> bool:
    found = _runtime_processes(run_dir)
    if not found:
        return False
    until = time.monotonic() + RECOVERY_SECONDS
    active = found
    while active:
        for pid in active:
            if os.name == "nt":
                subprocess.run(
                    ["taskkill", "/PID", str(pid), "/T", "/F"], stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL, timeout=5, check=False,
                )
            else:
                try:
                    os.kill(pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
            if time.monotonic() >= until:
                raise RuntimeError("abandoned real-cluster processes could not be confirmed stopped")
        time.sleep(POLL_SECONDS)
        active = _runtime_processes(run_dir)
    return True


class _Wait:
    def __init__(self, cancel_check: Callable[[], bool] | None, heartbeat: Callable[[], None] | None):
        self.cancel_check = cancel_check
        self.heartbeat = heartbeat
        self.next_heartbeat = 0.0

    def check(self) -> None:
        if self.cancel_check is not None and self.cancel_check():
            raise ClusterWaitCancelled("real-cluster launch cancelled while waiting on shared resources")
        observed = time.monotonic()
        if self.heartbeat is not None and observed >= self.next_heartbeat:
            self.heartbeat()
            self.next_heartbeat = observed + HEARTBEAT_SECONDS

    def cooldown(self, remaining: float) -> None:
        until = time.monotonic() + remaining
        while (remaining := until - time.monotonic()) > 0:
            self.check()
            time.sleep(min(remaining, POLL_SECONDS))


@contextmanager
def cluster_slot(
    *, cancel_check: Callable[[], bool] | None = None, heartbeat: Callable[[], None] | None = None,
) -> Iterator[ClusterLease]:
    root = _coordination_root()
    root.mkdir(parents=True, exist_ok=True, mode=0o700)
    wait = _Wait(cancel_check, heartbeat)
    while True:
        wait.check()
        handle = try_file_lock(root / "cluster.lock")
        if handle is not None:
            break
        time.sleep(POLL_SECONDS)
    with handle:
        path = root / "state.json"
        state = _load_state(path)
        if state.get("active"):
            run_dir = state.get("run_dir")
            if run_dir is not None:
                _recover_orphans(Path(run_dir))
                state = _completed_state(path, run_dir)
            else:
                state = {}
        if state:
            # Monotonic time prevents a wall clock change from shortening the
            # interval. Capping the wait handles a reboot or clock rollback.
            elapsed = min(time.time() - state["ended_at"], time.monotonic() - state["ended_monotonic"])
            wait.cooldown(COOLDOWN_SECONDS - max(0.0, elapsed))
            # A launcher killed in the middle of spawning may become visible
            # only after the first scan. Check again before admitting work.
            if recheck := state.get("pending_recheck"):
                target = Path(recheck)
                if _recover_orphans(target):
                    state = _completed_state(path, recheck)
                    wait.cooldown(COOLDOWN_SECONDS)
                    if _recover_orphans(target):
                        _completed_state(path, recheck)
                        raise RuntimeError("abandoned real-cluster processes restarted during recovery")
                state.pop("pending_recheck")
        wait.check()
        _save_state(path, {"active": True, "owner_pid": os.getpid()})
        lease = ClusterLease(path, state)
        try:
            yield lease
        finally:
            lease.release()
