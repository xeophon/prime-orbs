"""Warm local UNIX-socket worker hosting connection pools, standby VMs, and snapshot promotion."""

from __future__ import annotations

import contextlib
import hashlib
import json
import os
import socket
import socketserver
import sys
import threading
import time
from collections.abc import Mapping
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from prime_sandboxes import APIError, ImageClient, SandboxClient

from .config import DispatchJob, ProviderConfig
from .dispatcher import (
    ORB_MANAGED_LABEL,
    _poll_until_paused,
    default_log,
    list_active_sandboxes,
    run_dispatch,
    sync_known_orbs,
)
from .standby import ORB_STANDBY_LABEL, SnapshotPromoter, StandbyPool
from .state import SnapshotStore, orb_lock
from .transport import create_tuned_clients

DAEMON_SOCKET_ENV = "PRIME_ORBS_DAEMON_SOCKET"
_FORWARDED_ENV_PREFIXES = ("ORB_", "PRIME_ORB_", "AMP_", "PRIME_", "XDG_")
DEFERRED_PAUSE_GRACE_SECONDS = 60.0


def daemon_socket_path(state_dir: Path) -> Path:
    """Return a private UNIX domain socket path safely within the 108-byte sun_path limit."""
    direct = state_dir / "daemon.sock"
    if len(str(direct).encode("utf-8")) <= 96:
        return direct
    digest = hashlib.sha256(str(state_dir).encode("utf-8")).hexdigest()[:12]
    runtime_dir = Path(f"/tmp/prime-orbs-{os.getuid()}")
    runtime_dir.mkdir(parents=True, exist_ok=True)
    os.chmod(runtime_dir, 0o700)
    return runtime_dir / f"{digest}.sock"


class _ThreadingUnixStreamServer(socketserver.ThreadingMixIn, socketserver.UnixStreamServer):
    daemon_threads = True


class DispatchDaemon:
    """In-process UNIX-socket server reusing warm pools, standby VMs, and snapshot promotion."""

    def __init__(
        self,
        socket_path: Path,
        *,
        base_env: Mapping[str, str] | None = None,
        sandbox_client: SandboxClient | None = None,
        image_client: ImageClient | None = None,
        enable_standby_worker: bool = True,
    ) -> None:
        self.socket_path = socket_path
        self._base_env = dict(os.environ if base_env is None else base_env)
        if sandbox_client is None or image_client is None:
            _, tuned_sbx, tuned_img = create_tuned_clients(require_api_key=False)
            sandbox_client = sandbox_client or tuned_sbx
            image_client = image_client or tuned_img
        self.sandbox_client = sandbox_client
        self.image_client = image_client
        self._enable_standby_worker = enable_standby_worker

        self._base_config = ProviderConfig.from_env(self._base_env)
        self._base_state_dir_resolved = self._base_config.state_dir.resolve()
        self._store = SnapshotStore(self._base_config.state_dir)
        self.standby_pool = StandbyPool(
            self._base_config,
            self.sandbox_client,
            self.image_client,
            self._store,
            log_fn=default_log,
        )
        self.snapshot_promoter = SnapshotPromoter(
            self._base_config,
            self.sandbox_client,
            self._store,
            log_fn=default_log,
            on_promoted=self.standby_pool.register_project_snapshot,
            on_standby_ready=(
                self.standby_pool.adopt_project_standby
                if self._base_config.standby_count > 0
                and self._base_config.max_project_standbys > 0
                else None
            ),
        )
        self._authoritative_index = False
        self._server: _ThreadingUnixStreamServer | None = None
        self._thread: threading.Thread | None = None
        self._deferred_pause_lock = threading.Lock()
        self._deferred_pause_timers: dict[str, tuple[int, threading.Timer]] = {}
        self._deferred_pause_gen = 0
        self._deferred_pause_grace_seconds = DEFERRED_PAUSE_GRACE_SECONDS
        self._closed = False

    def schedule_deferred_pause(self, orb_id: str, sandbox_id: str) -> None:
        """Pause `sandbox_id` if no follow-up spawn arrives within the grace window."""
        with self._deferred_pause_lock:
            if self._closed:
                return
            prev = self._deferred_pause_timers.pop(orb_id, None)
            if prev is not None:
                prev[1].cancel()
            self._deferred_pause_gen += 1
            gen = self._deferred_pause_gen
            timer = threading.Timer(
                self._deferred_pause_grace_seconds,
                self._run_deferred_pause,
                args=(orb_id, sandbox_id, gen),
            )
            timer.daemon = True
            timer.name = f"prime-deferred-pause-{orb_id[:16]}"
            self._deferred_pause_timers[orb_id] = (gen, timer)
            timer.start()

    def cancel_deferred_pause(self, orb_id: str) -> None:
        with self._deferred_pause_lock:
            entry = self._deferred_pause_timers.pop(orb_id, None)
        if entry is not None:
            entry[1].cancel()

    def _run_deferred_pause(self, orb_id: str, sandbox_id: str, gen: int) -> None:
        try:
            with orb_lock(self._base_config.state_dir, orb_id, timeout_seconds=30.0):
                with self._deferred_pause_lock:
                    if self._closed:
                        return
                    entry = self._deferred_pause_timers.get(orb_id)
                    if entry is None or entry[0] != gen:
                        return
                    self._deferred_pause_timers.pop(orb_id, None)
                cur_id, cur_state = self._store.get_orb_sandbox_with_state(orb_id)
                if cur_id != sandbox_id or cur_state != "RUNNING":
                    return
                paused = self.sandbox_client.pause(sandbox_id)
                pause_ckpt_id = getattr(paused, "checkpoint_id", None)
                if pause_ckpt_id:
                    self._store.set_orb_checkpoint(orb_id, pause_ckpt_id)
                _poll_until_paused(
                    self.sandbox_client,
                    sandbox_id,
                    paused.error_message,
                    time.monotonic() + 120.0,
                )
                team_id = paused.team_id or self._store.get_orb_team(orb_id)
                self._store.set_orb_sandbox(
                    orb_id, sandbox_id, status="PAUSED", team_id=team_id
                )
                default_log(
                    f"Deferred safety pause completed for {orb_id} ({sandbox_id}) "
                    "after no follow-up spawn arrived"
                )
        except Exception as exc:
            default_log(f"Warning: deferred pause skipped for {orb_id} ({sandbox_id}): {exc}")

    def start(self) -> None:
        self.socket_path.parent.mkdir(parents=True, exist_ok=True)
        with contextlib.suppress(OSError):
            self.socket_path.unlink()

        # Prime matches labels with AND, so fetch the two independent inventories in parallel.
        team_id = self._base_config.default_spec.team_id
        standbys = None
        try:
            with ThreadPoolExecutor(max_workers=1, thread_name_prefix="prime-index") as pool:
                managed = pool.submit(
                    list_active_sandboxes, self.sandbox_client, ORB_MANAGED_LABEL, team_id
                )
                with contextlib.suppress(APIError):
                    standbys = list_active_sandboxes(
                        self.sandbox_client, ORB_STANDBY_LABEL, team_id
                    )
            sync_known_orbs(
                self.sandbox_client,
                self._store,
                managed.result() | (standbys or {}),
                team_id=team_id,
                log_fn=default_log,
            )
            self._authoritative_index = True
        except Exception as exc:
            default_log(f"Warning: initial orb index sync failed ({exc}); using label fallback")
            self._authoritative_index = False

        try:
            self.standby_pool.start(
                run_background_worker=self._enable_standby_worker, standbys=standbys
            )
        except Exception as exc:
            default_log(f"Warning: standby pool initialization skipped: {exc}")

        daemon = self

        class Handler(socketserver.StreamRequestHandler):
            def handle(self) -> None:
                raw_line = self.rfile.readline()
                if not raw_line:
                    return
                write_lock = threading.Lock()

                def send_event(payload: dict[str, object]) -> None:
                    encoded = (json.dumps(payload) + "\n").encode("utf-8")
                    with write_lock, contextlib.suppress(BrokenPipeError, OSError):
                        self.wfile.write(encoded)
                        self.wfile.flush()

                def log_fn(msg: str) -> None:
                    send_event({"type": "log", "line": f"[prime-orbs] {msg}"})

                try:
                    request = json.loads(raw_line.decode("utf-8"))
                    job_overrides = request.get("env") or {}
                    merged_env = dict(daemon._base_env)
                    for key in list(merged_env):
                        if key.startswith("ORB_") and key != "ORB_IMAGE":
                            merged_env.pop(key, None)
                    for key, val in job_overrides.items():
                        merged_env[str(key)] = str(val)

                    job = DispatchJob.from_env(merged_env)
                    has_provider_override = any(
                        k.startswith(("PRIME_", "XDG_")) or k == "HOME"
                        for k in job_overrides
                    )
                    config = (
                        ProviderConfig.from_env(merged_env)
                        if has_provider_override
                        else daemon._base_config
                    )
                    same_state_dir = (
                        True
                        if not has_provider_override
                        else config.state_dir.resolve() == daemon._base_state_dir_resolved
                    )
                    same_scope = same_state_dir and (
                        config.default_spec.team_id == daemon._base_config.default_spec.team_id
                    )
                    run_dispatch(
                        job,
                        config,
                        sandbox_client=daemon.sandbox_client,
                        image_client=daemon.image_client,
                        store=daemon._store if same_state_dir else None,
                        log_fn=log_fn,
                        authoritative_index=daemon._authoritative_index and same_scope,
                        standby_claim_fn=daemon.standby_pool.claim if same_state_dir else None,
                        project_standby_claim_fn=(
                            daemon.standby_pool.claim_project if same_state_dir else None
                        ),
                        project_standby_touch_fn=(
                            daemon.standby_pool.register_project_snapshot
                            if same_state_dir
                            else None
                        ),
                        on_snapshot_saved=(
                            daemon.snapshot_promoter.submit if same_state_dir else None
                        ),
                        on_live_snapshot=(
                            daemon.snapshot_promoter.submit_live_snapshot
                            if same_state_dir
                            else None
                        ),
                        on_deferred_pause=(
                            daemon.schedule_deferred_pause if same_state_dir else None
                        ),
                        on_cancel_deferred_pause=(
                            daemon.cancel_deferred_pause if same_state_dir else None
                        ),
                    )
                    # Claims wake the worker themselves, after reserving their VM. Waking it
                    # earlier can let pre-warming take the only paused standby after idle.
                    if same_state_dir and job.operation == "spawn":
                        daemon.standby_pool.touch_activity()
                    send_event({"type": "done", "exit_code": 0})
                except Exception as exc:
                    send_event(
                        {
                            "type": "done",
                            "exit_code": 1,
                            "error": f"[prime-orbs] Error: {exc}",
                        }
                    )

        old_umask = os.umask(0o177)
        try:
            server = _ThreadingUnixStreamServer(str(self.socket_path), Handler)
        finally:
            os.umask(old_umask)
        os.chmod(self.socket_path, 0o600)

        self._server = server
        self._thread = threading.Thread(
            target=server.serve_forever, name="prime-orbs-daemon", daemon=True
        )
        self._thread.start()

    def close(self) -> None:
        with self._deferred_pause_lock:
            self._closed = True
            pending_timers = [t for _, t in self._deferred_pause_timers.values()]
            self._deferred_pause_timers.clear()
        for timer in pending_timers:
            timer.cancel()
        if self._server is not None:
            self._server.shutdown()
            self._server.server_close()
            self._server = None
        if self._thread is not None:
            self._thread.join(timeout=5.0)
            self._thread = None
        self.standby_pool.close()
        self.snapshot_promoter.close()
        with contextlib.suppress(OSError):
            self.socket_path.unlink()

    def __enter__(self) -> DispatchDaemon:
        self.start()
        return self

    def __exit__(self, *_exc: object) -> None:
        self.close()


def send_job_to_daemon(
    socket_path: str | Path,
    environ: Mapping[str, str] | None = None,
) -> int | None:
    """Send current ORB_* job to a running DispatchDaemon."""
    env = os.environ if environ is None else environ
    forwarded = {k: v for k, v in env.items() if k.startswith(_FORWARDED_ENV_PREFIXES)}
    try:
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        sock.connect(str(socket_path))
    except OSError:
        return None

    with sock:
        payload = (json.dumps({"env": forwarded}) + "\n").encode("utf-8")
        sock.sendall(payload)
        reader = sock.makefile("r", encoding="utf-8")
        for line in reader:
            event = json.loads(line)
            kind = event.get("type")
            if kind == "log":
                print(event["line"], file=sys.stderr, flush=True)
            elif kind == "done":
                err = event.get("error")
                if err:
                    print(err, file=sys.stderr, flush=True)
                return int(event.get("exit_code", 1))
    return None
