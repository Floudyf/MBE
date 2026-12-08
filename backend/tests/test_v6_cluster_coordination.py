from __future__ import annotations

import json
import subprocess
import sys
import time
from pathlib import Path

import pytest

from backend.app.services import v5_formal_run_store as store, v5_formal_scheduler as scheduler
from backend.app.services import v6_cluster_coordination as coordination


_OWNER = """
import os
import sys
import time
from pathlib import Path
from backend.app.services.v6_cluster_coordination import cluster_slot

directory = Path(sys.argv[1])
with cluster_slot() as lease:
    lease.mark_supervisor(directory / "runtime")
    (directory / "ready").touch()
    if sys.argv[2] == "crash":
        os._exit(9)
    until = time.monotonic() + 10
    while not (directory / "release").exists():
        if time.monotonic() > until:
            raise TimeoutError("parent did not release test owner")
        time.sleep(0.01)
    lease.supervisor_finished()
"""


@pytest.fixture
def isolated(monkeypatch, tmp_path):
    monkeypatch.setenv("MBE_CLUSTER_COORDINATION_ROOT", str(tmp_path))
    monkeypatch.setattr(coordination, "COOLDOWN_SECONDS", 0.12)
    monkeypatch.setattr(coordination, "POLL_SECONDS", 0.01)
    monkeypatch.setattr(coordination, "HEARTBEAT_SECONDS", 0.01)
    return tmp_path


def wait_file(path: Path) -> None:
    until = time.monotonic() + 5
    while not path.exists():
        if time.monotonic() > until:
            pytest.fail(f"test subprocess did not publish {path.name}")
        time.sleep(0.01)


def test_waiter_sees_other_process_and_cooldown_survives_process_exit(isolated):
    owner = subprocess.Popen([sys.executable, "-c", _OWNER, str(isolated), "hold"])
    try:
        wait_file(isolated / "ready")
        pulses = []
        with pytest.raises(coordination.ClusterWaitCancelled):
            with coordination.cluster_slot(
                cancel_check=lambda: len(pulses) >= 3, heartbeat=lambda: pulses.append(time.monotonic()),
            ):
                pytest.fail("cross-process lock admitted an overlapping run")
        assert len(pulses) == 3
        (isolated / "release").touch()
        assert owner.wait(timeout=5) == 0
        state = json.loads((isolated / "state.json").read_text())

        def early_cancel() -> bool:
            return time.monotonic() - state["ended_monotonic"] >= 0.06

        with pytest.raises(coordination.ClusterWaitCancelled):
            with coordination.cluster_slot(cancel_check=early_cancel):
                pytest.fail("cancellation never reached cooldown wait")
        with coordination.cluster_slot():
            assert time.monotonic() - state["ended_monotonic"] >= coordination.COOLDOWN_SECONDS - 0.005
        assert json.loads((isolated / "state.json").read_text()) == state
    finally:
        if owner.poll() is None:
            owner.kill()
            owner.wait(timeout=5)


def test_abandoned_launch_recovered_and_rechecked_before_next_owner(isolated, monkeypatch):
    child = subprocess.run([sys.executable, "-c", _OWNER, str(isolated), "crash"], timeout=5)
    assert child.returncode == 9
    assert json.loads((isolated / "state.json").read_text())["active"]
    recovered = []

    def recover(directory: Path) -> bool:
        recovered.append((directory, time.monotonic()))
        return False

    monkeypatch.setattr(coordination, "_recover_orphans", recover)
    with coordination.cluster_slot():
        assert [item[0] for item in recovered] == [isolated / "runtime"] * 2
        assert recovered[1][1] - recovered[0][1] >= coordination.COOLDOWN_SECONDS - 0.005
    assert json.loads((isolated / "state.json").read_text())["active"] is False


def test_stale_recovery_failure_keeps_durable_owner_and_refuses_overlap(isolated, monkeypatch):
    child = subprocess.run([sys.executable, "-c", _OWNER, str(isolated), "crash"], timeout=5)
    assert child.returncode == 9
    snapshot = (isolated / "state.json").read_bytes()

    def failed_recovery(directory: Path) -> bool:
        assert directory == isolated / "runtime"
        raise RuntimeError("candidate supervisor is still alive")

    monkeypatch.setattr(coordination, "_recover_orphans", failed_recovery)
    with pytest.raises(RuntimeError, match="supervisor is still alive"):
        with coordination.cluster_slot():
            pytest.fail("an unrecovered real process must block admission")
    assert (isolated / "state.json").read_bytes() == snapshot


def test_group_worker_ownership_is_visible_across_processes(monkeypatch, tmp_path):
    monkeypatch.setattr(store, "ROOT_DIR", tmp_path)
    group = store.create_group({"execution_backend": "real_cluster"})
    group_id = group["run_group_id"]
    directory = store.group_dir(group_id)
    command = """
import sys
import time
from pathlib import Path
from backend.app.services.v6_cluster_coordination import try_file_lock

directory = Path(sys.argv[1])
with try_file_lock(directory / "worker.lock"):
    (directory / "lock_claimed").touch()
    time.sleep(10)
"""
    owner = subprocess.Popen([sys.executable, "-c", command, str(directory)])
    try:
        wait_file(directory / "lock_claimed")
        assert scheduler.worker_active(group_id)
        scheduler.start(group_id)
        assert store.read_group(group_id)["status"] == "queued"
    finally:
        if owner.poll() is None:
            owner.kill()
        owner.wait(timeout=5)
    assert not scheduler.worker_active(group_id)
