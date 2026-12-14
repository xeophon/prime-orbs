"""Adaptive base + project-snapshot standby pool and async ORB_SNAPSHOT_ID memory promoter."""

from __future__ import annotations

import contextlib
import hashlib
import threading
import time
from collections import OrderedDict
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor

from prime_sandboxes import (
    APIError,
    CreateSandboxRequest,
    ImageClient,
    Sandbox,
    SandboxClient,
)

from .config import DispatchJob, OrbSpec, ProviderConfig, scope_label
from .dispatcher import (
    ORB_TEMPLATE_LABEL,
    STANDBY_AMP_REFRESH_SCRIPT,
    TEMPLATE_PREWARM_SCRIPT,
    LogFn,
    _execute_when_gateway_ready,
    _poll_until_paused,
    _prefetch_gateway_auth_async,
    _prepare_low_rtt_sandbox,
    _safe_delete_checkpoint,
    _safe_delete_sandbox,
    _speculative_resume_for_bootstrap,
    default_log,
    expire_stale_project_snapshots,
    get_unlisted_sandboxes,
    list_active_sandboxes,
    project_snapshot_for_spec,
    project_standby_key,
    snapshot_memory_mode,
    stale_project_checkpoint,
    warm_template_key,
)
from .images import resolve_prime_image
from .state import SnapshotStore
from .transport import prewarm_api_connection, prewarm_gateway_transport

ORB_STANDBY_LABEL = "amp-orb-standby"


def standby_key_label(key: str) -> str:
    digest = hashlib.sha256(key.encode("utf-8")).hexdigest()[:16]
    return f"amp-orb-standby-key:{digest}"


def _extract_restored_checkpoint_id(sandbox: Sandbox) -> str | None:
    """Return `restoredFromCheckpointId` from `Sandbox.advanced_configs` when present."""
    adv = getattr(sandbox, "advanced_configs", None)
    if adv is None:
        return None
    raw = getattr(adv, "model_extra", None)
    if not isinstance(raw, dict):
        raw = adv if isinstance(adv, dict) else None
    if not isinstance(raw, dict):
        return None
    ckpt = raw.get("restoredFromCheckpointId")
    return str(ckpt).strip() if ckpt else None


class SnapshotPromoter:
    """Boot a clean VM from a shared filesystem checkpoint and save its memory for reuse."""

    def __init__(
        self,
        config: ProviderConfig,
        sandbox_client: SandboxClient,
        store: SnapshotStore,
        *,
        log_fn: LogFn = default_log,
        on_promoted: Callable[[str, OrbSpec], None] | None = None,
        on_standby_ready: Callable[[str, OrbSpec, Sandbox], bool] | None = None,
    ) -> None:
        self._config = config
        self._client = sandbox_client
        self._store = store
        self._log = log_fn
        self._on_promoted = on_promoted
        self._on_standby_ready = on_standby_ready
        self._lock = threading.Lock()
        self._inflight: set[str] = set()
        self._executor = ThreadPoolExecutor(max_workers=2, thread_name_prefix="prime-snap-warm")
        self._closed = False

    def submit(self, orb_snapshot_id: str, disk_checkpoint_id: str, spec: OrbSpec) -> None:
        if spec.gpu_count > 0:
            return
        with self._lock:
            if self._closed or orb_snapshot_id in self._inflight:
                return
            self._inflight.add(orb_snapshot_id)
        self._executor.submit(self._promote_sync, orb_snapshot_id, disk_checkpoint_id, spec)

    def submit_live_snapshot(
        self,
        orb_id: str,
        sandbox_id: str,
        orb_snapshot_id: str,
        spec: OrbSpec,
        ttl_seconds: int | None,
    ) -> None:
        """Fire a live filesystem checkpoint + promotion off the `pause` critical path.

        Called during Amp's mid-setup `pause(ORB_SNAPSHOT_ID) -> spawn` cycle while the VM stays
        RUNNING, so `pause` returns immediately without waiting for `POST /checkpoints`.
        """
        if spec.gpu_count > 0:
            return
        with self._lock:
            if self._closed or orb_snapshot_id in self._inflight:
                return
            self._inflight.add(orb_snapshot_id)
        self._executor.submit(
            self._live_checkpoint_and_promote_sync,
            orb_id,
            sandbox_id,
            orb_snapshot_id,
            spec,
            ttl_seconds,
        )

    def _live_checkpoint_and_promote_sync(
        self,
        orb_id: str,
        sandbox_id: str,
        orb_snapshot_id: str,
        spec: OrbSpec,
        ttl_seconds: int | None,
    ) -> str | None:
        try:
            current_ckpt, current_mode = self._store.get_project_snapshot_entry(
                orb_snapshot_id, team_id=spec.team_id
            )
            target_mode = snapshot_memory_mode(spec)
            if current_ckpt and current_mode == target_mode:
                if self._on_promoted is not None:
                    self._on_promoted(orb_snapshot_id, spec)
                return current_ckpt

            t0 = time.monotonic()
            ckpt = self._client.checkpoint(sandbox_id, ttl_seconds=ttl_seconds)
            elapsed_ms = int((time.monotonic() - t0) * 1000)
            previous = self._store.set_project_snapshot(
                orb_snapshot_id, ckpt.id, mode="uploading", team_id=spec.team_id
            )
            if (
                previous
                and previous != ckpt.id
                and previous not in self._store.referenced_checkpoint_ids()
            ):
                _safe_delete_checkpoint(self._client, previous, time.monotonic() + 60.0)
            self._log(
                f"Live-checkpointed {sandbox_id} ({ckpt.id}) for snapshot {orb_snapshot_id} "
                f"in {elapsed_ms}ms (async); promoting in background"
            )
            return self._promote_body(orb_snapshot_id, ckpt.id, spec)
        except Exception as exc:
            self._log(
                f"Warning: async live snapshot checkpoint skipped for {orb_id} "
                f"({sandbox_id}, {orb_snapshot_id}): {exc}"
            )
            return None
        finally:
            with self._lock:
                self._inflight.discard(orb_snapshot_id)

    def promote_now(
        self, orb_snapshot_id: str, disk_checkpoint_id: str, spec: OrbSpec
    ) -> str | None:
        """Run finalize + memory promotion synchronously (useful in deterministic tests)."""
        return self._promote_sync(orb_snapshot_id, disk_checkpoint_id, spec)

    def _promote_sync(
        self, orb_snapshot_id: str, disk_checkpoint_id: str, spec: OrbSpec
    ) -> str | None:
        try:
            return self._promote_body(orb_snapshot_id, disk_checkpoint_id, spec)
        except Exception as exc:
            self._log(f"Warning: snapshot memory promotion skipped for {orb_snapshot_id}: {exc}")
            return None
        finally:
            with self._lock:
                self._inflight.discard(orb_snapshot_id)

    def _promote_body(
        self,
        orb_snapshot_id: str,
        disk_checkpoint_id: str,
        spec: OrbSpec,
    ) -> str | None:
        current_ckpt, current_mode = self._store.get_project_snapshot_entry(
            orb_snapshot_id, team_id=spec.team_id
        )
        target_mode = snapshot_memory_mode(spec)
        if current_ckpt and current_mode == target_mode:
            if self._on_promoted is not None:
                self._on_promoted(orb_snapshot_id, spec)
            return current_ckpt

        deadline = time.monotonic() + 300.0

        # Step 1: Ensure the source disk checkpoint is DURABLE (off the thread's pause path!).
        durable_disk = self._client.wait_for_checkpoint(
            disk_checkpoint_id, timeout_seconds=max(10.0, deadline - time.monotonic())
        )
        if durable_disk.has_memory:
            raise ValueError("A private pause checkpoint cannot be promoted to a project snapshot")
        disk_checkpoint_id = durable_disk.id
        self._store.set_project_snapshot(
            orb_snapshot_id, disk_checkpoint_id, mode="disk", team_id=spec.team_id
        )

        # Step 2: Boot a clean VM from that disk checkpoint, warm `amp` in RAM, and pause.
        # When the standby pool wants a standby for this project snapshot, label, size, and
        # hedge-place it on a low-RTT node so it can be adopted directly!
        adoptable = self._on_standby_ready is not None
        proj_key = project_standby_key(orb_snapshot_id, spec)
        ts = int(time.time())
        base_name = f"amp-proj-standby-{ts}" if adoptable else f"amp-snap-warm-{ts}"
        vm_labels = (
            [ORB_STANDBY_LABEL, standby_key_label(proj_key)]
            if adoptable
            else [ORB_TEMPLATE_LABEL]
        )
        self._log(
            f"Promoting project snapshot {orb_snapshot_id} ({disk_checkpoint_id}, "
            f"scope={scope_label(spec.team_id)}) to a bootable memory checkpoint ..."
        )

        def _make_promo_req(idx: int) -> CreateSandboxRequest:
            suffix = "" if idx == 0 else f"-{idx}"
            return CreateSandboxRequest(
                name=f"{base_name}{suffix}",
                checkpoint_id=disk_checkpoint_id,
                cpu_cores=spec.cpu_cores,
                memory_gb=spec.memory_gb,
                timeout_minutes=spec.timeout_minutes if adoptable else 30,
                idle_timeout_minutes=spec.idle_timeout_minutes if adoptable else None,
                region=spec.region,
                team_id=spec.team_id,
                network_allowlist=spec.network_allowlist if adoptable else None,
                network_denylist=spec.network_denylist if adoptable else None,
                labels=vm_labels,
            )

        created, _ = _prepare_low_rtt_sandbox(
            self._client,
            _make_promo_req,
            config=self._config,
            script=TEMPLATE_PREWARM_SCRIPT,
            base_envs={"PRIME_ORB_UPDATE_AMP": "1"},
            enable_hedging=adoptable,
            deadline=deadline,
            action_label="snapshot memory prewarm",
            log=self._log,
        )
        adopted = False
        try:
            paused = self._client.pause(created.id)
            paused_sbx = _poll_until_paused(
                self._client, created.id, paused.error_message, deadline
            )
            durable = self._client.wait_for_checkpoint(
                paused.checkpoint_id, timeout_seconds=max(10.0, deadline - time.monotonic())
            )
            self._store.set_project_snapshot(
                orb_snapshot_id,
                durable.id,
                mode=target_mode,
                team_id=spec.team_id,
                disk_checkpoint_id=disk_checkpoint_id,
            )
            if self._on_standby_ready is not None:
                with contextlib.suppress(Exception):
                    adopted = bool(self._on_standby_ready(orb_snapshot_id, spec, paused_sbx))
        finally:
            if not adopted:
                _safe_delete_sandbox(self._client, created.id)

        self._log(
            f"Promoted project snapshot {orb_snapshot_id} -> memory checkpoint {durable.id}"
            + (f" (adopted standby {created.id})" if adopted else "")
        )
        if not adopted and self._on_promoted is not None:
            self._on_promoted(orb_snapshot_id, spec)
        return durable.id

    def close(self) -> None:
        with self._lock:
            self._closed = True
        self._executor.shutdown(wait=False, cancel_futures=True)


class StandbyPool:
    """Maintains pre-placed base + active-project standby VMs (single-RPC hot claim)."""

    def __init__(
        self,
        config: ProviderConfig,
        sandbox_client: SandboxClient,
        image_client: ImageClient,
        store: SnapshotStore,
        *,
        log_fn: LogFn = default_log,
        maintenance_interval_seconds: float = 15.0,
    ) -> None:
        self._config = config
        self._client = sandbox_client
        self._image_client = image_client
        self._store = store
        self._log = log_fn
        self._target_count = config.standby_count
        self._max_project_standbys = (
            config.max_project_standbys if config.standby_count > 0 else 0
        )
        self._hot_seconds = config.standby_hot_seconds
        self._maintenance_interval = maintenance_interval_seconds

        self._lock = threading.Lock()
        self._wake_event = threading.Event()
        self._stop_event = threading.Event()
        # bucket_key -> list[(sandbox_id, status)] where status is "RUNNING" or "PAUSED"
        self._pool: dict[str, list[tuple[str, str]]] = {}
        self._standby_checkpoints: dict[str, str] = {}
        self._creating_count: dict[str, int] = {}
        # LRU of active project snapshots: bucket_key -> (orb_snapshot_id, OrbSpec)
        self._project_targets: OrderedDict[str, tuple[str, OrbSpec]] = OrderedDict()
        self._last_activity = time.monotonic()
        self._default_key: str | None = None
        self._default_image: str | None = None
        self._thread: threading.Thread | None = None
        self._replenish_executor = ThreadPoolExecutor(
            max_workers=2, thread_name_prefix="prime-standby-replenish"
        )
        self._last_snapshot_gc = 0.0
        self._last_api_keepalive = 0.0
        self._last_gateway_keepalive = 0.0
        self._gateway_keepalive_interval = 90.0
        self._last_amp_refresh = 0.0
        self._amp_refresh_interval = 900.0

    def start(
        self, *, run_background_worker: bool = True, standbys: dict[str, Sandbox] | None = None
    ) -> None:
        resolved_image = resolve_prime_image(
            self._config.default_spec.image,
            self._image_client,
            team_id=self._config.default_spec.team_id,
        )
        self._default_image = resolved_image
        self._default_key = warm_template_key(resolved_image, self._config.default_spec)
        self.reconcile(standbys)
        if run_background_worker and self._target_count > 0:
            self._thread = threading.Thread(
                target=self._worker_loop, name="prime-orbs-standby", daemon=True
            )
            self._thread.start()

    def register_project_snapshot(self, orb_snapshot_id: str, spec: OrbSpec) -> None:
        """Mark `orb_snapshot_id` active so the standby worker pre-places a hot VM for it."""
        if self._max_project_standbys <= 0 or spec.gpu_count > 0:
            return
        key = project_standby_key(orb_snapshot_id, spec)
        evicted_ids: list[str] = []
        with self._lock:
            self._last_activity = time.monotonic()
            self._project_targets.pop(key, None)
            self._project_targets[key] = (orb_snapshot_id, spec)
            while len(self._project_targets) > self._max_project_standbys:
                evicted_key, _ = self._project_targets.popitem(last=False)
                for sbx_id, _ in self._pool.pop(evicted_key, ()):
                    evicted_ids.append(sbx_id)
                self._store.set_standby_ids(evicted_key, [])
            self._wake_event.set()

        for sbx_id in evicted_ids:
            self._log(f"Draining LRU-evicted project standby sandbox {sbx_id}")
            _safe_delete_sandbox(self._client, sbx_id)

    def _project_quota_unlocked(self, proj_key: str) -> int:
        if self._max_project_standbys <= 0 or self._target_count <= 0:
            return 0
        if self._project_targets and proj_key == next(reversed(self._project_targets)):
            return max(1, self._target_count)
        return 1

    def adopt_project_standby(
        self,
        orb_snapshot_id: str,
        spec: OrbSpec,
        sandbox: Sandbox,
    ) -> bool:
        """Adopt a freshly promoted PAUSED/RUNNING VM directly into the project standby bucket.

        If the pool is currently hot (recent activity) and the VM is PAUSED, resumes it in the
        background or synchronously so the next thread claims it in a single RPC.
        Returns True when the pool took ownership (caller must not delete `sandbox`).
        """
        if self._max_project_standbys <= 0 or spec.gpu_count > 0:
            return False
        if sandbox.status not in ("RUNNING", "PAUSED"):
            return False

        key = project_standby_key(orb_snapshot_id, spec)
        ckpt_id, _ = project_snapshot_for_spec(self._store, orb_snapshot_id, spec)
        evicted_ids: list[str] = []
        status = sandbox.status
        if status == "PAUSED" and not self._is_idle():
            _prefetch_gateway_auth_async(self._client, sandbox.id)
            resumed = _speculative_resume_for_bootstrap(
                self._client, sandbox.id, time.monotonic() + 120.0, self._log
            )
            if resumed is not None:
                try:
                    _execute_when_gateway_ready(
                        self._client,
                        sandbox.id,
                        STANDBY_AMP_REFRESH_SCRIPT,
                        envs=None,
                        user=self._config.orb_user,
                        deadline=time.monotonic() + 120.0,
                        action_label="adopted standby readiness probe",
                        resuming=True,
                        retry_resume_baseline_error=resumed.error_message,
                        log=self._log,
                    )
                    status = "RUNNING"
                except Exception:
                    status = "PAUSED"

        with self._lock:
            if self._stop_event.is_set():
                return False
            self._last_activity = time.monotonic()
            self._project_targets.pop(key, None)
            self._project_targets[key] = (orb_snapshot_id, spec)
            while len(self._project_targets) > self._max_project_standbys:
                evicted_key, _ = self._project_targets.popitem(last=False)
                for sbx_id, _ in self._pool.pop(evicted_key, ()):
                    self._standby_checkpoints.pop(sbx_id, None)
                    evicted_ids.append(sbx_id)
                self._store.set_standby_ids(evicted_key, [])

            bucket = self._pool.setdefault(key, [])
            quota = self._project_quota_unlocked(key)
            if any(sid == sandbox.id for sid, _ in bucket) or len(bucket) >= quota:
                adopted = False
            else:
                if status == "RUNNING":
                    bucket.insert(0, (sandbox.id, "RUNNING"))
                else:
                    bucket.append((sandbox.id, "PAUSED"))
                if ckpt_id:
                    self._standby_checkpoints[sandbox.id] = ckpt_id
                self._store.set_standby_ids(key, [sid for sid, _ in bucket])
                adopted = True
            self._wake_event.set()

        for sbx_id in evicted_ids:
            self._log(f"Draining LRU-evicted project standby sandbox {sbx_id}")
            _safe_delete_sandbox(self._client, sbx_id)
        return adopted

    def reconcile(self, standbys: dict[str, Sandbox] | None = None) -> None:
        """Re-adopt live base & project standby VMs across restarts; drain stale/excess ones."""
        default_team = self._config.default_spec.team_id
        expected_scope_suffix = f"|scope={scope_label(default_team)}"
        claimed_orb_ids = set(self._store.all_orb_sandboxes().values())
        valid_snapshots = self._store.all_project_snapshots(team_id=default_team)
        persisted = self._store.all_standby_ids()

        for key in persisted:
            if (
                key.startswith("snap:")
                and key.endswith(expected_scope_suffix)
                and len(self._project_targets) < self._max_project_standbys
            ):
                snap_part = key.rsplit("|", 3)[0].removeprefix("snap:")
                if snap_part in valid_snapshots:
                    for orb_type in (None, *self._config.orb_types):
                        spec = self._config.resolve_spec(
                            DispatchJob("spawn", "", orb_type=orb_type)
                        )
                        if spec.gpu_count == 0 and project_standby_key(snap_part, spec) == key:
                            self._project_targets[key] = (snap_part, spec)
                            break

        if standbys is None:
            standbys = {}
            with contextlib.suppress(APIError):
                standbys = list_active_sandboxes(self._client, ORB_STANDBY_LABEL, default_team)
        discovered_by_id = {
            sid: sbx for sid, sbx in standbys.items() if sid not in claimed_orb_ids
        }
        persisted_id_set = {sid for ids in persisted.values() for sid in ids}
        missing = persisted_id_set - claimed_orb_ids - discovered_by_id.keys()
        discovered_by_id.update(get_unlisted_sandboxes(self._client, missing))

        allowed_quotas: dict[str, int] = {}
        expected_ckpt_by_key: dict[str, str | None] = {}
        if self._target_count > 0 and self._default_key:
            allowed_quotas[self._default_key] = self._target_count
            expected_ckpt_by_key[self._default_key] = (
                self._store.get_warm_template(self._default_key)
                if self._config.warm_template_enabled
                else None
            )
        if self._max_project_standbys > 0:
            for proj_key, (snap_id, spec) in self._project_targets.items():
                allowed_quotas[proj_key] = self._project_quota_unlocked(proj_key)
                expected_ckpt_by_key[proj_key], _ = project_snapshot_for_spec(
                    self._store, snap_id, spec
                )

        label_to_key = {standby_key_label(k): k for k in allowed_quotas}
        grouped: dict[str, list[Sandbox]] = {k: [] for k in allowed_quotas}
        to_delete: list[str] = []

        # Safety check: if a RUNNING standby candidate is NOT in our persisted standby list,
        # probe it before draining so a daemon started against a fresh/empty `state_dir` never
        # mistakes a live claimed user orb (which permanently carries `amp-orb-standby`) for an
        # unclaimed standby VM!
        for sbx in discovered_by_id.values():
            matched_key = next(
                (label_to_key[lbl] for lbl in sbx.labels if lbl in label_to_key), None
            )
            if sbx.id not in persisted_id_set and sbx.status == "RUNNING":
                if self._has_active_orb_bootstrap(sbx.id):
                    self._log(
                        f"Skipping active claimed orb sandbox {sbx.id} during standby reconcile"
                    )
                    continue
            restored_ckpt = _extract_restored_checkpoint_id(sbx)
            expected_ckpt = (
                expected_ckpt_by_key.get(matched_key) if matched_key is not None else None
            )
            if (
                matched_key is not None
                and expected_ckpt
                and restored_ckpt
                and restored_ckpt != expected_ckpt
            ):
                self._log(
                    f"Draining outdated standby sandbox {sbx.id} "
                    f"(checkpoint {restored_ckpt} != {expected_ckpt})"
                )
                to_delete.append(sbx.id)
                continue
            if (
                matched_key is not None
                and sbx.status in ("RUNNING", "PAUSED")
                and len(grouped[matched_key]) < allowed_quotas[matched_key]
            ):
                grouped[matched_key].append(sbx)
            else:
                to_delete.append(sbx.id)

        with self._lock:
            self._pool.clear()
            self._standby_checkpoints.clear()
            for old_key in set(persisted) - set(allowed_quotas):
                self._store.set_standby_ids(old_key, [])
            for key, items in grouped.items():
                items.sort(key=lambda s: 0 if s.status == "RUNNING" else 1)
                if items:
                    self._pool[key] = [(s.id, s.status) for s in items]
                exp_ckpt = expected_ckpt_by_key.get(key)
                for s in items:
                    rc = _extract_restored_checkpoint_id(s) or exp_ckpt
                    if rc:
                        self._standby_checkpoints[s.id] = rc
                self._store.set_standby_ids(key, [s.id for s in items])
            running_reconciled = [
                sid
                for items in self._pool.values()
                for sid, st in items
                if st == "RUNNING"
            ]

        # Creating or resuming a standby already runs the guest preparation script. Don't
        # take it back out of rotation for another update on the first maintenance pass.
        if not running_reconciled:
            self._last_amp_refresh = self._last_gateway_keepalive = time.monotonic()
        for sbx_id in running_reconciled:
            _prefetch_gateway_auth_async(self._client, sbx_id)

        for sbx_id in to_delete:
            self._log(f"Draining unneeded standby sandbox {sbx_id}")
            _safe_delete_sandbox(self._client, sbx_id)

    def claim(
        self,
        spec: OrbSpec,
        deadline: float,
        log: LogFn,
    ) -> tuple[str, bool] | None:
        if self._target_count <= 0 or spec.gpu_count > 0 or not self._default_image:
            return None
        image = self._default_image
        if spec.image not in (self._config.default_spec.image, image):
            # An override can still be another alias for the pool image.
            image = resolve_prime_image(
                spec.image, self._image_client, deadline=deadline, team_id=spec.team_id
            )
        key = warm_template_key(image, spec)
        if key != self._default_key:
            return None
        return self._claim_from_bucket(key, deadline, log)

    def claim_project(
        self,
        orb_snapshot_id: str,
        spec: OrbSpec,
        deadline: float,
        log: LogFn,
    ) -> tuple[str, bool] | None:
        if self._max_project_standbys <= 0 or spec.gpu_count > 0:
            return None
        return self._claim_from_bucket(project_standby_key(orb_snapshot_id, spec), deadline, log)

    def _claim_from_bucket(
        self,
        key: str,
        deadline: float,
        log: LogFn,
    ) -> tuple[str, bool] | None:
        while True:
            with self._lock:
                self._last_activity = time.monotonic()
                bucket = self._pool.get(key)
                if not bucket:
                    self._wake_event.set()
                    return None
                candidate_id, known_status = bucket.pop(0)
                self._standby_checkpoints.pop(candidate_id, None)
                self._store.set_standby_ids(key, [sid for sid, _ in bucket])
                self._wake_event.set()

            # Single-RPC fast path: skip GET /sandbox/{id} completely when already RUNNING!
            if known_status == "RUNNING":
                log(f"Claimed hot RUNNING standby sandbox {candidate_id} (0-GET fast path)")
                return candidate_id, True

            log(f"Waking pre-placed standby sandbox {candidate_id}")
            _prefetch_gateway_auth_async(self._client, candidate_id)
            resumed = _speculative_resume_for_bootstrap(self._client, candidate_id, deadline, log)
            if resumed is not None:
                return resumed.id, False
            _safe_delete_sandbox(self._client, candidate_id)

    def replenish_once(self) -> Sandbox | None:
        """Synchronously create one missing base or active-project standby VM."""
        if self._target_count <= 0:
            return None

        target = self._pick_next_replenish_target()
        if target is None:
            return None
        return self._run_replenish_target(target)

    def _run_replenish_target(
        self, target: tuple[str, str | None, OrbSpec]
    ) -> Sandbox | None:
        key, orb_snapshot_id, spec = target
        try:
            if orb_snapshot_id is not None:
                sbx = self._create_project_standby(key, orb_snapshot_id, spec)
            else:
                assert self._default_image is not None
                sbx = self._create_base_standby(key, self._default_image, spec)
            if sbx is None:
                return None

            status = "RUNNING"
            if self._is_idle():
                cooled = self._cool_standby(sbx)
                if cooled is not None:
                    sbx = cooled
                    status = "PAUSED"

            with self._lock:
                if self._stop_event.is_set():
                    return sbx
                bucket = self._pool.setdefault(key, [])
                if status == "RUNNING":
                    bucket.insert(0, (sbx.id, "RUNNING"))
                else:
                    bucket.append((sbx.id, "PAUSED"))
                self._store.set_standby_ids(key, [sid for sid, _ in bucket])
            return sbx
        finally:
            with self._lock:
                self._creating_count[key] = max(0, self._creating_count.get(key, 1) - 1)

    def _pick_next_replenish_target(self) -> tuple[str, str | None, OrbSpec] | None:
        stale_ids: list[str] = []

        with self._lock:
            for proj_key in list(self._project_targets):
                snap_id, spec = self._project_targets[proj_key]
                ckpt_id, _ = project_snapshot_for_spec(self._store, snap_id, spec)
                if ckpt_id is None:
                    self._project_targets.pop(proj_key, None)
                    for sid, _ in self._pool.pop(proj_key, ()):
                        stale_ids.append(sid)
                    self._store.set_standby_ids(proj_key, [])

            if self._target_count > 0 and self._default_key is not None:
                # 1. Most-recently-used ready project snapshots first so active repos always keep
                # a hot project standby ready before replenishing the fallback base standby.
                target: tuple[str, str | None, OrbSpec] | None = None
                for proj_key, (snap_id, spec) in reversed(list(self._project_targets.items())):
                    ckpt_id, mode = project_snapshot_for_spec(self._store, snap_id, spec)
                    if not ckpt_id or mode == "uploading":
                        continue
                    quota = self._project_quota_unlocked(proj_key)
                    cur = len(self._pool.get(proj_key, ())) + self._creating_count.get(proj_key, 0)
                    if cur < quota:
                        self._creating_count[proj_key] = (
                            self._creating_count.get(proj_key, 0) + 1
                        )
                        target = (proj_key, snap_id, spec)
                        break

                # 2. Base standby pool next
                if target is None:
                    cur = len(self._pool.get(self._default_key, ())) + self._creating_count.get(
                        self._default_key, 0
                    )
                    if cur < self._target_count:
                        self._creating_count[self._default_key] = (
                            self._creating_count.get(self._default_key, 0) + 1
                        )
                        target = (
                            self._default_key,
                            None,
                            self._config.default_spec,
                        )
            else:
                target = None

        for sid in stale_ids:
            _safe_delete_sandbox(self._client, sid)
        return target

    def cool_idle_now(self) -> int:
        """Pause any RUNNING standby VMs if the pool has been idle past `standby_hot_seconds`."""
        if not self._is_idle():
            return 0
        cooled = 0
        failed: set[str] = set()
        while self._is_idle():
            # Pop the candidate out of the pool before pausing so a concurrent spawn can never
            # claim a VM that is in the middle of being paused!
            with self._lock:
                picked: tuple[str, str] | None = None
                for key, items in self._pool.items():
                    for idx, (sid, st) in enumerate(items):
                        if st == "RUNNING" and sid not in failed:
                            items.pop(idx)
                            picked = (key, sid)
                            break
                    if picked is not None:
                        break
            if picked is None:
                break

            key, sbx_id = picked
            final_status: str | None = None
            with contextlib.suppress(APIError):
                sbx = self._client.get(sbx_id)
                if sbx.status == "RUNNING" and self._cool_standby(sbx) is not None:
                    final_status = "PAUSED"
                    cooled += 1
                elif sbx.status in ("RUNNING", "PAUSED"):
                    final_status = sbx.status

            if final_status is not None:
                with self._lock:
                    bucket = self._pool.setdefault(key, [])
                    if final_status == "RUNNING":
                        # Leave a failed pause claimable until the next maintenance pass.
                        failed.add(sbx_id)
                        bucket.insert(0, (sbx_id, "RUNNING"))
                    else:
                        bucket.append((sbx_id, "PAUSED"))
                    self._store.set_standby_ids(key, [sid for sid, _ in bucket])
            else:
                with self._lock:
                    bucket = self._pool.get(key, [])
                    self._store.set_standby_ids(key, [sid for sid, _ in bucket])
        return cooled

    def _has_active_orb_bootstrap(self, sandbox_id: str) -> bool:
        """Return True when `sandbox_id` is actively running an Amp orb bootstrap/headless agent."""
        try:
            res = self._client.execute_command(
                sandbox_id,
                "test -f /home/user/.amp/http-headless.pid "
                "|| pgrep -f 'amp orb bootstrap|amp --dangerously-allow-all --headless' >/dev/null",
                working_dir="/",
                timeout=5,
                user=self._config.orb_user,
            )
            return res.exit_code == 0
        except Exception:
            return False

    def ping_running_standby_gateways_now(self) -> int:
        """Keep the gateway -> node tunnel warm on RUNNING standbys so claims complete in ~250ms."""
        pinged = 0
        with self._lock:
            running_ids = [
                sid
                for items in self._pool.values()
                for sid, st in items
                if st == "RUNNING"
            ]
        for sbx_id in running_ids:
            with contextlib.suppress(Exception):
                res = self._client.execute_command(
                    sbx_id,
                    "true",
                    working_dir="/",
                    timeout=5,
                    user=self._config.orb_user,
                )
                if res.exit_code == 0:
                    pinged += 1
        return pinged

    def refresh_standby_tokens_now(self) -> int:
        """Keep RUNNING standby `gatewayAuth` tokens & HTTP/2 connections warm."""
        auth_cache = getattr(self._client, "_auth_cache", None)
        get_or_refresh = getattr(auth_cache, "get_or_refresh", None)
        if not callable(get_or_refresh):
            return 0
        with self._lock:
            running_ids = [
                sid
                for items in self._pool.values()
                for sid, st in items
                if st == "RUNNING"
            ]
        refreshed = 0
        warmed_gateways: set[str] = set()
        for sbx_id in running_ids:
            with contextlib.suppress(Exception):
                auth = get_or_refresh(sbx_id)
                gw = (
                    str(auth.get("gateway_url") or "").rstrip("/")
                    if isinstance(auth, dict)
                    else ""
                )
                if gw and gw not in warmed_gateways:
                    if prewarm_gateway_transport(self._client, sbx_id):
                        warmed_gateways.add(gw)
                refreshed += 1
        return refreshed

    def refresh_standby_amp_cli_now(self) -> int:
        """Update `amp` CLI & prepared-release marker inside RUNNING standby VMs in background.

        Keeps hot standbys on the latest published Amp CLI so the next thread skips the ~4-5s
        in-guest self-update + restart cycle during `amp orb bootstrap`.
        """
        refreshed = 0
        with self._lock:
            candidates = [
                (key, sid)
                for key, items in self._pool.items()
                for sid, st in items
                if st == "RUNNING"
            ]
        for key, sbx_id in candidates:
            # Pop the candidate out of the pool while updating so a concurrent claim never runs
            # `amp orb bootstrap` against a binary mid-replacement!
            with self._lock:
                bucket = self._pool.get(key)
                if not bucket:
                    continue
                idx = next(
                    (i for i, (sid, st) in enumerate(bucket) if sid == sbx_id and st == "RUNNING"),
                    None,
                )
                if idx is None:
                    continue
                bucket.pop(idx)
            alive = False
            try:
                res = self._client.execute_command(
                    sbx_id,
                    STANDBY_AMP_REFRESH_SCRIPT,
                    working_dir="/",
                    timeout=60,
                    user=self._config.orb_user,
                )
                alive = res.exit_code == 0
                if alive:
                    refreshed += 1
            except Exception as exc:
                self._log(f"Warning: standby Amp CLI refresh skipped for {sbx_id}: {exc}")
                with contextlib.suppress(APIError):
                    sbx = self._client.get(sbx_id)
                    alive = sbx.status == "RUNNING"
            with self._lock:
                if alive and not self._stop_event.is_set():
                    bucket = self._pool.setdefault(key, [])
                    bucket.insert(0, (sbx_id, "RUNNING"))
                    self._store.set_standby_ids(key, [sid for sid, _ in bucket])
                else:
                    bucket = self._pool.get(key, [])
                    self._store.set_standby_ids(key, [sid for sid, _ in bucket])
            if not alive:
                _safe_delete_sandbox(self._client, sbx_id)
        return refreshed

    def touch_activity(self) -> None:
        """Record recent provider activity and wake the standby worker to pre-warm paused VMs."""
        with self._lock:
            self._last_activity = time.monotonic()
            has_paused = any(
                st == "PAUSED" for items in self._pool.values() for _, st in items
            )
            if has_paused:
                self._wake_event.set()

    def _is_idle(self) -> bool:
        with self._lock:
            elapsed = time.monotonic() - self._last_activity
        return elapsed >= self._hot_seconds

    def _create_base_standby(
        self, key: str, resolved_image: str, spec: OrbSpec
    ) -> Sandbox | None:
        if spec.gpu_count > 0:
            return None
        deadline = time.monotonic() + 240.0
        ts = int(time.time())
        name = f"amp-orb-standby-{ts}"
        labels = [ORB_STANDBY_LABEL, standby_key_label(key)]
        warm_ckpt = (
            self._store.get_warm_template(key) if self._config.warm_template_enabled else None
        )

        if warm_ckpt:
            def _make_warm_req(idx: int) -> CreateSandboxRequest:
                suffix = "" if idx == 0 else f"-{idx}"
                return CreateSandboxRequest(
                    name=f"{name}{suffix}",
                    checkpoint_id=warm_ckpt,
                    restore_memory=True,
                    timeout_minutes=spec.timeout_minutes,
                    idle_timeout_minutes=spec.idle_timeout_minutes,
                    region=spec.region,
                    team_id=spec.team_id,
                    network_allowlist=spec.network_allowlist,
                    network_denylist=spec.network_denylist,
                    labels=labels,
                )

            try:
                prepared, _ = _prepare_low_rtt_sandbox(
                    self._client,
                    _make_warm_req,
                    config=self._config,
                    script=STANDBY_AMP_REFRESH_SCRIPT,
                    base_envs=None,
                    enable_hedging=True,
                    deadline=deadline,
                    action_label="standby readiness probe",
                    log=self._log,
                )
                with self._lock:
                    self._standby_checkpoints[prepared.id] = warm_ckpt
                self._log(f"Prepared warm base standby {prepared.id}")
                return prepared.model_copy(update={"status": "RUNNING"})
            except APIError:
                self._store.remove_warm_template(key)
            except Exception as exc:
                self._log(f"Warning: failed to prepare warm base standby: {exc}")
                return None

        def _make_cold_req(idx: int) -> CreateSandboxRequest:
            suffix = "" if idx == 0 else f"-{idx}"
            return CreateSandboxRequest(
                name=f"{name}{suffix}",
                docker_image=resolved_image,
                arch=spec.arch,
                cpu_cores=spec.cpu_cores,
                memory_gb=spec.memory_gb,
                disk_size_gb=spec.disk_size_gb,
                timeout_minutes=spec.timeout_minutes,
                idle_timeout_minutes=spec.idle_timeout_minutes,
                region=spec.region,
                team_id=spec.team_id,
                network_allowlist=spec.network_allowlist,
                network_denylist=spec.network_denylist,
                labels=labels,
            )

        try:
            prewarmed, _ = _prepare_low_rtt_sandbox(
                self._client,
                _make_cold_req,
                config=self._config,
                script=TEMPLATE_PREWARM_SCRIPT,
                base_envs={"PRIME_ORB_UPDATE_AMP": "1"},
                enable_hedging=True,
                deadline=deadline,
                action_label="standby prewarm",
                log=self._log,
            )
            self._log(f"Prepared warm base standby {prewarmed.id}")
            return prewarmed.model_copy(update={"status": "RUNNING"})
        except Exception as exc:
            self._log(f"Warning: failed to prepare base standby: {exc}")
            return None

    def _create_project_standby(
        self, key: str, orb_snapshot_id: str, spec: OrbSpec
    ) -> Sandbox | None:
        if spec.gpu_count > 0:
            return None
        ckpt_id, snap_mode = project_snapshot_for_spec(self._store, orb_snapshot_id, spec)
        if not ckpt_id or snap_mode == "uploading":
            return None

        deadline = time.monotonic() + 240.0
        ts = int(time.time())
        name = f"amp-proj-standby-{ts}"
        labels = [ORB_STANDBY_LABEL, standby_key_label(key)]
        use_memory = snap_mode == snapshot_memory_mode(spec)

        def _make_proj_req(idx: int) -> CreateSandboxRequest:
            suffix = "" if idx == 0 else f"-{idx}"
            common = dict(
                name=f"{name}{suffix}",
                checkpoint_id=ckpt_id,
                timeout_minutes=spec.timeout_minutes,
                idle_timeout_minutes=spec.idle_timeout_minutes,
                region=spec.region,
                team_id=spec.team_id,
                network_allowlist=spec.network_allowlist,
                network_denylist=spec.network_denylist,
                labels=labels,
            )
            if use_memory:
                return CreateSandboxRequest(restore_memory=True, **common)
            return CreateSandboxRequest(
                cpu_cores=spec.cpu_cores,
                memory_gb=spec.memory_gb,
                **common,
            )

        try:
            prepared, _ = _prepare_low_rtt_sandbox(
                self._client,
                _make_proj_req,
                config=self._config,
                script=STANDBY_AMP_REFRESH_SCRIPT if use_memory else TEMPLATE_PREWARM_SCRIPT,
                base_envs=None if use_memory else {"PRIME_ORB_UPDATE_AMP": "1"},
                enable_hedging=True,
                deadline=deadline,
                action_label="standby readiness probe" if use_memory else "standby prewarm",
                log=self._log,
            )
            with self._lock:
                self._standby_checkpoints[prepared.id] = ckpt_id
            self._log(f"Prepared warm project standby ({orb_snapshot_id}) {prepared.id}")
            return prepared.model_copy(update={"status": "RUNNING"})
        except APIError as exc:
            self._log(f"Warning: project standby create failed for {orb_snapshot_id} ({exc})")
            if stale_project_checkpoint(exc):
                self._store.remove_project_snapshot(
                    orb_snapshot_id, team_id=spec.team_id, checkpoint_id=ckpt_id
                )
            return None
        except Exception as exc:
            self._log(
                f"Warning: failed to prepare project standby ({orb_snapshot_id}): {exc}"
            )
            return None

    def _cool_standby(self, sandbox: Sandbox) -> Sandbox | None:
        deadline = time.monotonic() + 120.0
        try:
            paused = self._client.pause(sandbox.id)
            cooled = _poll_until_paused(self._client, sandbox.id, paused.error_message, deadline)
            self._log(f"Auto-paused idle standby sandbox {sandbox.id}")
            return cooled
        except Exception as exc:
            self._log(f"Warning: could not auto-pause standby sandbox {sandbox.id}: {exc}")
            return None

    def _replenish_batch(self) -> bool:
        """Create up to 2 missing standby VMs concurrently; return True if any succeeded."""
        if self._target_count <= 0:
            return False
        targets: list[tuple[str, str | None, OrbSpec]] = []
        while not self._stop_event.is_set() and len(targets) < 2:
            target = self._pick_next_replenish_target()
            if target is None:
                break
            targets.append(target)
        if not targets:
            return False
        if len(targets) == 1:
            return self._run_replenish_target(targets[0]) is not None
        futures = [self._replenish_executor.submit(self._run_replenish_target, t) for t in targets]
        any_created = False
        for fut in futures:
            with contextlib.suppress(Exception):
                if fut.result() is not None:
                    any_created = True
        return any_created

    def _resume_reconciled_standbys(self) -> None:
        """Warm PAUSED standbys back to RUNNING while the pool is within its hot window."""
        if self._is_idle():
            return
        while not self._stop_event.is_set() and not self._is_idle():
            # Pop the candidate out of the pool while resuming so a concurrent spawn never races
            # a duplicate POST /resume against the same standby VM.
            with self._lock:
                picked: tuple[str, str] | None = None
                for key, items in self._pool.items():
                    for idx, (sid, st) in enumerate(items):
                        if st == "PAUSED":
                            items.pop(idx)
                            picked = (key, sid)
                            break
                    if picked is not None:
                        break
            if picked is None:
                break

            key, sbx_id = picked
            _prefetch_gateway_auth_async(self._client, sbx_id)
            resume_deadline = time.monotonic() + 120.0
            resumed = _speculative_resume_for_bootstrap(
                self._client, sbx_id, resume_deadline, self._log
            )
            ready = False
            if resumed is not None:
                try:
                    _execute_when_gateway_ready(
                        self._client,
                        sbx_id,
                        STANDBY_AMP_REFRESH_SCRIPT,
                        envs=None,
                        user=self._config.orb_user,
                        deadline=resume_deadline,
                        action_label="paused standby pre-warm",
                        resuming=True,
                        retry_resume_baseline_error=resumed.error_message,
                        log=self._log,
                    )
                    ready = True
                except Exception as exc:
                    self._log(f"Warning: paused standby pre-warm failed for {sbx_id}: {exc}")
            if ready:
                with self._lock:
                    bucket = self._pool.setdefault(key, [])
                    bucket.insert(0, (sbx_id, "RUNNING"))
                    self._store.set_standby_ids(key, [sid for sid, _ in bucket])
                self._log(f"Pre-warmed paused standby sandbox {sbx_id} to RUNNING")
            else:
                with self._lock:
                    self._standby_checkpoints.pop(sbx_id, None)
                    bucket = self._pool.get(key, [])
                    self._store.set_standby_ids(key, [sid for sid, _ in bucket])
                _safe_delete_sandbox(self._client, sbx_id)

    def roll_outdated_standbys_now(self) -> int:
        """Drain idle standbys whose source checkpoint was superseded (e.g. daily warm-template)."""
        stale_ids: list[str] = []
        with self._lock:
            expected_by_key: dict[str, str | None] = {}
            if self._default_key and self._config.warm_template_enabled:
                expected_by_key[self._default_key] = self._store.get_warm_template(
                    self._default_key
                )
            for proj_key, (snap_id, spec) in self._project_targets.items():
                ckpt_id, mode = project_snapshot_for_spec(self._store, snap_id, spec)
                if ckpt_id and mode != "uploading":
                    expected_by_key[proj_key] = ckpt_id

            for key, expected_ckpt in expected_by_key.items():
                if not expected_ckpt:
                    continue
                bucket = self._pool.get(key)
                if not bucket:
                    continue
                kept: list[tuple[str, str]] = []
                for sid, st in bucket:
                    rec_ckpt = self._standby_checkpoints.get(sid)
                    if rec_ckpt and rec_ckpt != expected_ckpt:
                        self._standby_checkpoints.pop(sid, None)
                        stale_ids.append(sid)
                    else:
                        kept.append((sid, st))
                if len(kept) != len(bucket):
                    self._pool[key] = kept
                    self._store.set_standby_ids(key, [sid for sid, _ in kept])

        for sid in stale_ids:
            self._log(f"Rolling over standby sandbox {sid} after checkpoint refresh")
            _safe_delete_sandbox(self._client, sid)
        return len(stale_ids)

    def _worker_loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                if not self._stop_event.is_set():
                    self.roll_outdated_standbys_now()
                while not self._stop_event.is_set():
                    if not self._replenish_batch():
                        break
                if not self._stop_event.is_set():
                    if self._is_idle():
                        self.cool_idle_now()
                    else:
                        self._resume_reconciled_standbys()
                if not self._stop_event.is_set():
                    self.refresh_standby_tokens_now()
                now = time.monotonic()
                if not self._stop_event.is_set() and (now - self._last_api_keepalive) >= 60.0:
                    self._last_api_keepalive = now
                    api_client = getattr(self._client, "client", None)
                    if api_client is not None:
                        prewarm_api_connection(api_client)
                if (
                    not self._stop_event.is_set()
                    and not self._is_idle()
                    and (now - self._last_gateway_keepalive) >= self._gateway_keepalive_interval
                ):
                    self._last_gateway_keepalive = now
                    self.ping_running_standby_gateways_now()
                if (
                    not self._stop_event.is_set()
                    and not self._is_idle()
                    and (now - self._last_amp_refresh) >= self._amp_refresh_interval
                ):
                    self._last_amp_refresh = now
                    self.refresh_standby_amp_cli_now()
                if not self._stop_event.is_set() and (now - self._last_snapshot_gc) >= 300.0:
                    self._last_snapshot_gc = now
                    expire_stale_project_snapshots(
                        self._client,
                        self._store,
                        ttl_seconds=self._config.snapshot_ttl_seconds,
                        log_fn=self._log,
                    )
            except Exception as exc:
                self._log(f"Warning: standby pool maintenance error: {exc}")

            self._wake_event.wait(timeout=self._maintenance_interval)
            self._wake_event.clear()

    def close(self) -> None:
        """Stop background worker without deleting persisted standby VMs (re-adopted on restart)."""
        self._stop_event.set()
        self._wake_event.set()
        if self._thread is not None:
            self._thread.join(timeout=5.0)
            self._thread = None
        self._replenish_executor.shutdown(wait=False, cancel_futures=True)
