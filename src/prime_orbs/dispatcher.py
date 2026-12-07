"""Core Amp self-hosted orb lifecycle dispatcher backed by Prime Sandboxes."""

from __future__ import annotations

import contextlib
import hashlib
import sys
import threading
import time
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import UTC, datetime

from prime_sandboxes import (
    APIError,
    CommandResponse,
    CommandTimeoutError,
    CreateSandboxRequest,
    ImageClient,
    Sandbox,
    SandboxClient,
    SandboxNotRunningError,
)

try:
    from prime_sandboxes.sandbox import (
        _is_retryable_reachability_error as _sdk_is_retryable_reachability_error,
    )
except ImportError:  # pragma: no cover

    def _sdk_is_retryable_reachability_error(_exc: BaseException) -> bool:
        return False


from .config import DispatchJob, OrbSpec, ProviderConfig, scope_label, sdk_team_param
from .images import resolve_prime_image
from .state import SnapshotStore, orb_lock
from .transport import create_tuned_clients, prewarm_gateway_transport

ORB_MANAGED_LABEL = "amp-orb"
ORB_TEMPLATE_LABEL = "amp-orb-template"
TERMINAL_STATUSES = frozenset({"TERMINATED", "TIMEOUT", "ERROR"})

BOOTSTRAP_SCRIPT = """\
set -eu
export HOME="${HOME:-/home/user}" USER="${USER:-user}"
export LOGNAME="${LOGNAME:-$USER}"
amp_dirs="$HOME/.amp/bin:/opt/git/bin:$HOME/.local/bin:$HOME/.nix-profile/bin"
export PATH="$amp_dirs:/usr/local/bin:/usr/bin:/bin:${PATH:-}"
cd "$HOME" 2>/dev/null || cd /
if ! command -v amp >/dev/null 2>&1; then
  echo "amp CLI binary not found on PATH ($PATH)" >&2
  exit 127
fi
if [ -n "${PRIME_ORB_SKIP_BOOTSTRAP_UPDATE:-}" ] && [ -d "$HOME/.amp" ]; then
  : > "$HOME/.amp/skip-next-headless-update" 2>/dev/null || true
fi
(
  trap '' HUP
  if [ -n "${PRIME_ORB_SKIP_BOOTSTRAP_UPDATE:-}" ]; then
    export AMP_SKIP_UPDATE_CHECK=1
  fi
  exec amp orb bootstrap </dev/null >>"${HOME}/.amp-bootstrap.log" 2>&1
) </dev/null >/dev/null 2>&1 &
"""

ACTOR_RTT_PROBE_SCRIPT = """\
set -eu
actor_url="${AMP_URL:-https://ampcode.com}"
actor_url="${actor_url%/}/actors"
curl -o /dev/null -s --max-time 4 \
  -w 'AMP_RTT_SAMPLE %{time_appconnect} %{time_starttransfer}\\n' "$actor_url" \
  -o /dev/null \
  -w 'AMP_RTT_SAMPLE %{time_appconnect} %{time_starttransfer}\\n' "$actor_url" \
  2>/dev/null || true
"""

_RTT_ABORT_PRELUDE = """\
if [ -n "${PRIME_ORB_ABORT_ABOVE_RTT_MS:-}" ] && command -v curl >/dev/null 2>&1; then
  actor_url="${AMP_URL:-https://ampcode.com}"
  actor_url="${actor_url%/}/actors"
  rtt_out="$(curl -o /dev/null -s --max-time 4 \
    -w 'AMP_RTT_SAMPLE %{time_appconnect} %{time_starttransfer}\\n' "$actor_url" \
    -o /dev/null \
    -w 'AMP_RTT_SAMPLE %{time_appconnect} %{time_starttransfer}\\n' "$actor_url" \
    2>/dev/null || true)"
  rtt_verdict="$(printf '%s\\n' "$rtt_out" | awk -v lim="$PRIME_ORB_ABORT_ABOVE_RTT_MS" '
    $1 == "AMP_RTT_SAMPLE" {
      tls = $2 + 0; ttfb = $3 + 0;
      if (ttfb > 0 && ttfb > tls) {
        ms = (ttfb - tls) * 1000.0;
        if (!seen || ms < best) { best = ms; seen = 1 }
      }
    }
    END {
      if (seen) {
        if (best > (lim + 0)) printf "ABORT %.1f\\n", best;
        else printf "OK %.1f\\n", best;
      }
    }')"
  case "$rtt_verdict" in
    ABORT\\ *)
      printf 'AMP_ACTOR_RTT_ABORT_MS=%s\\n' "${rtt_verdict#ABORT }"
      exit 0
      ;;
    OK\\ *)
      printf 'AMP_ACTOR_RTT_MS=%s\\n' "${rtt_verdict#OK }"
      ;;
  esac
fi"""

TEMPLATE_PREWARM_SCRIPT = f"""\
set -euo pipefail
export HOME="${{HOME:-/home/user}}"
export USER="${{USER:-user}}"
export LOGNAME="${{LOGNAME:-$USER}}"
amp_dirs="$HOME/.amp/bin:/opt/git/bin:$HOME/.local/bin:$HOME/.nix-profile/bin"
export PATH="$amp_dirs:/usr/local/bin:/usr/bin:/bin:${{PATH:-}}"
cd "$HOME" 2>/dev/null || cd /
{_RTT_ABORT_PRELUDE}
cfg_settings="${{HOME}}/.config/amp/settings.json"
mkdir -p "${{HOME}}/.config/amp" "${{HOME}}/.amp"
[ -f "$cfg_settings" ] || printf '{{}}\\n' > "$cfg_settings"
if [ "${{PRIME_ORB_UPDATE_AMP:-1}}" = "1" ] && command -v amp >/dev/null 2>&1; then
  amp update --porcelain || true
fi
host="$(hostname 2>/dev/null || true)"
if [ -n "$host" ] && ! getent hosts "$host" >/dev/null 2>&1; then
  if [ -w /etc/hosts ]; then
    printf '127.0.0.1 %s\\n' "$host" >> /etc/hosts || true
  elif command -v sudo >/dev/null 2>&1; then
    sudo -n sh -c 'printf "127.0.0.1 %s\\n" "$1" >> /etc/hosts' _ "$host" >/dev/null 2>&1 || true
  fi
fi
amp_bin="$(command -v amp 2>/dev/null || true)"
if [ -n "$amp_bin" ]; then
  # Fault the full ~150MB single-file amp binary into guest RAM/page cache so memory-forked
  # and standby VMs skip cold virtio-blk reads when bootstrap and headless launch amp.
  cat "$amp_bin" >/dev/null 2>&1 || true
  amp_ver="$("$amp_bin" --version 2>/dev/null | awk '{{print $1}}' || true)"
  if [ -n "$amp_ver" ]; then
    # Tell amp-headless-update-binary the preinstalled CLI release so it checks
    # cli-version.txt via curl (~70ms) instead of spawning a second `amp update` (~400ms)
    # when the binary is already current, and write skip-next-headless-update when we
    # just updated against Amp's release server so the next start skips even the curl RTT.
    printf 'template %s\\n' "$amp_ver" > "${{HOME}}/.amp/prepared-headless-release"
    if [ "${{PRIME_ORB_UPDATE_AMP:-1}}" = "1" ]; then
      : > "${{HOME}}/.amp/skip-next-headless-update"
    fi
  fi
fi
ws_settings="${{HOME}}/workspace/.amp/settings.json"
mkdir -p "${{HOME}}/workspace/.amp"
[ -f "$ws_settings" ] || printf '{{}}\\n' > "$ws_settings"
if [ -d "${{HOME}}/workspace/repo" ]; then
  repo_settings="${{HOME}}/workspace/repo/.amp/settings.json"
  mkdir -p "${{HOME}}/workspace/repo/.amp"
  [ -f "$repo_settings" ] || printf '{{}}\\n' > "$repo_settings"
fi
getent ahosts ampcode.com tunnel.ampcode.com static.ampcode.com >/dev/null 2>&1 || true
rm -f "${{HOME}}/.amp-bootstrap.log"
sync
"""

STANDBY_AMP_REFRESH_SCRIPT = f"""\
set -euo pipefail
export HOME="${{HOME:-/home/user}}"
export USER="${{USER:-user}}"
export LOGNAME="${{LOGNAME:-$USER}}"
amp_dirs="$HOME/.amp/bin:/opt/git/bin:$HOME/.local/bin:$HOME/.nix-profile/bin"
export PATH="$amp_dirs:/usr/local/bin:/usr/bin:/bin:${{PATH:-}}"
{_RTT_ABORT_PRELUDE}
amp_bin="$(command -v amp 2>/dev/null || true)"
[ -n "$amp_bin" ] || exit 0
marker="${{HOME}}/.amp/prepared-headless-release"
cur_ver=""
if [ -f "$marker" ]; then
  read -r _ cur_ver _ < "$marker" || true
fi
if [ -z "$cur_ver" ]; then
  cur_ver="$("$amp_bin" --version 2>/dev/null | awk '{{print $1}}' || true)"
fi
ver_url="https://static.ampcode.com/cli/cli-version.txt"
latest_ver="$(curl -fsSL --max-time 5 "$ver_url" 2>/dev/null || true)"
if [ -n "$latest_ver" ] && [ "$cur_ver" != "$latest_ver" ]; then
  "$amp_bin" update --porcelain || true
fi
# Fault the full ~150MB single-file amp binary into guest RAM/page cache AND invoke
# `--version` + `orb bootstrap --help` so Bun extracts `/tmp/.bun-1000-*.node` (~3MB
# native addon) into tmpfs and faults CLI subcommand bytecode + git/TLS pages ahead of time.
cat "$amp_bin" >/dev/null 2>&1 || true
git_bin="$(command -v git 2>/dev/null || true)"
if [ -n "$git_bin" ]; then
  cat "$git_bin" /etc/ssl/certs/ca-certificates.crt >/dev/null 2>&1 || true
fi
cur_ver_fresh="$("$amp_bin" --version 2>/dev/null | awk '{{print $1}}' || true)"
"$amp_bin" orb bootstrap --help >/dev/null 2>&1 || true
if [ -n "$cur_ver_fresh" ]; then
  cur_ver="$cur_ver_fresh"
fi
if [ -n "$cur_ver" ]; then
  mkdir -p "${{HOME}}/.amp"
  printf 'template %s\\n' "$cur_ver" > "$marker"
  if [ -n "$latest_ver" ] && [ "$cur_ver" = "$latest_ver" ]; then
    : > "${{HOME}}/.amp/skip-next-headless-update"
  fi
fi
"""

LogFn = Callable[[str], None]
# Returns `(sandbox_id, optimistic_running)` or None
StandbyClaimFn = Callable[[str, OrbSpec, float, LogFn], tuple[str, bool] | None]
ProjectStandbyClaimFn = Callable[[str, OrbSpec, float, LogFn], tuple[str, bool] | None]
ProjectStandbyTouchFn = Callable[[str, OrbSpec], None]
SnapshotSavedFn = Callable[[str, str, OrbSpec], None]
LiveSnapshotFn = Callable[[str, str, str, OrbSpec, int | None], None]
DeferredPauseFn = Callable[[str, str], None]
CancelDeferredPauseFn = Callable[[str], None]


def default_log(message: str) -> None:
    print(f"[prime-orbs] {message}", file=sys.stderr, flush=True)


def orb_id_label(orb_id: str) -> str:
    return f"amp-orb:{orb_id}"


def orb_labels(orb_id: str, orb_type: str | None = None) -> list[str]:
    labels = [ORB_MANAGED_LABEL, orb_id_label(orb_id)]
    if orb_type:
        labels.append(f"amp-orb-type:{orb_type}")
    return labels


def warm_template_key(resolved_image: str, spec: OrbSpec) -> str:
    arch = spec.arch or "amd64"
    return (
        f"{resolved_image}|cpu={spec.cpu_cores:g}|mem={spec.memory_gb:g}"
        f"|disk={spec.disk_size_gb:g}|arch={arch}|scope={scope_label(spec.team_id)}"
    )


def project_standby_key(orb_snapshot_id: str, spec: OrbSpec) -> str:
    return (
        f"snap:{orb_snapshot_id}|cpu={spec.cpu_cores:g}|mem={spec.memory_gb:g}"
        f"|scope={scope_label(spec.team_id)}"
    )


def snapshot_memory_mode(spec: OrbSpec) -> str:
    return f"memory:{spec.cpu_cores:g}:{spec.memory_gb:g}"


def _aware_utc(ts: datetime) -> datetime:
    return ts.replace(tzinfo=UTC) if ts.tzinfo is None else ts


def _remaining(deadline: float, *, floor: float = 0.25) -> float:
    left = deadline - time.monotonic()
    if left <= 0:
        raise TimeoutError("Dispatch operation exceeded configured time budget")
    return max(floor, left)


def _fast_poll_delay(elapsed: float) -> float:
    """Poll tightly during short boot/resume/pause windows, then ease off."""
    if elapsed < 1.5:
        return 0.08
    if elapsed < 4.0:
        return 0.15
    if elapsed < 15.0:
        return 0.25
    if elapsed < 45.0:
        return 0.5
    return 1.0


def _deterministic_idempotency_key(orb_id: str, generation: int, source_tag: str) -> str:
    digest = hashlib.sha256(f"{orb_id}:{generation}:{source_tag}".encode()).hexdigest()
    return digest[:32]


def _invalidate_gateway_auth(client: SandboxClient, sandbox_id: str) -> None:
    auth_cache = getattr(client, "_auth_cache", None)
    invalidate = getattr(auth_cache, "invalidate", None)
    if callable(invalidate):
        with contextlib.suppress(Exception):
            invalidate(sandbox_id)


def _prefetch_gateway_auth_async(client: SandboxClient, sandbox_id: str) -> None:
    """Refresh gateway auth and warm the gateway HTTP/2 TLS pool concurrently during boot/resume."""
    auth_cache = getattr(client, "_auth_cache", None)
    get_or_refresh = getattr(auth_cache, "get_or_refresh", None)
    if not callable(get_or_refresh):
        return

    def _worker() -> None:
        with contextlib.suppress(Exception):
            if not prewarm_gateway_transport(client, sandbox_id):
                get_or_refresh(sandbox_id)

    threading.Thread(
        target=_worker, name=f"prime-auth-prefetch-{sandbox_id[:12]}", daemon=True
    ).start()


def _is_waiting_for_image_build(sandbox: Sandbox) -> bool:
    return sandbox.status == "PENDING" and bool(getattr(sandbox, "pending_image_build_id", None))


def _has_cached_gateway_auth(client: SandboxClient, sandbox_id: str) -> bool:
    """Return True when `client` already holds a live `gatewayAuth` token for `sandbox_id`."""
    auth_cache = getattr(client, "_auth_cache", None)
    raw_map = getattr(auth_cache, "_auth_cache", None)
    return isinstance(raw_map, dict) and sandbox_id in raw_map


def _can_resume_gateway_direct(client: SandboxClient, sandbox_id: str) -> bool:
    """Return True when `client` can go straight to the gateway after `POST /resume`."""
    if _has_cached_gateway_auth(client, sandbox_id):
        return True
    auth_cache = getattr(client, "_auth_cache", None)
    return callable(getattr(auth_cache, "get_or_refresh", None)) and hasattr(
        client, "_command_pool"
    )


def _await_new_sandbox_for_bootstrap(
    client: SandboxClient,
    created: Sandbox,
    deadline: float,
) -> Sandbox:
    """Return `created` immediately when `gatewayAuth` is already seeded and no image build
    is pending, so `_launch_bootstrap_when_ready` hits the low-latency HTTP/2 gateway directly
    instead of paying serialized `GET /sandbox/{id}` control-plane round-trips first."""
    if created.status == "RUNNING":
        return created
    if _has_cached_gateway_auth(client, created.id) and not _is_waiting_for_image_build(created):
        _prefetch_gateway_auth_async(client, created.id)
        return created
    return _poll_until_running(client, created, deadline)


def _is_retryable_bootstrap_error(exc: BaseException) -> bool:
    if _sdk_is_retryable_reachability_error(exc):
        return True
    return isinstance(exc, (APIError, CommandTimeoutError))


def _extract_orb_id_from_labels(sandbox: Sandbox) -> str | None:
    prefix = "amp-orb:"
    for label in sandbox.labels:
        if label.startswith(prefix) and len(label) > len(prefix):
            return label[len(prefix) :]
    return None


def sync_known_orbs(
    client: SandboxClient,
    store: SnapshotStore,
    *,
    team_id: str | None = None,
    log_fn: LogFn = default_log,
) -> dict[str, str]:
    """Reconcile `store.orb_sandboxes` once on daemon startup for O(0)-GET new-thread checks."""
    reconciled: dict[str, str] = {}
    states: dict[str, str] = {}
    teams: dict[str, str | None] = {}

    stored_orbs = store.all_orb_sandboxes()
    listed_by_id: dict[str, Sandbox] = {}
    by_orb: dict[str, list[Sandbox]] = {}
    cursor: str | None = None
    seen_cursors: set[str] = set()
    while True:
        page = client.list(
            team_id=sdk_team_param(team_id),
            labels=[ORB_MANAGED_LABEL],
            per_page=100,
            cursor=cursor,
        )
        for sbx in page.sandboxes:
            listed_by_id[sbx.id] = sbx
            if sbx.status in TERMINAL_STATUSES:
                continue
            orb_id = _extract_orb_id_from_labels(sbx)
            if orb_id:
                by_orb.setdefault(orb_id, []).append(sbx)
        if not page.has_next or not page.next_cursor or page.next_cursor in seen_cursors:
            break
        seen_cursors.add(page.next_cursor)
        cursor = page.next_cursor

    for orb_id, sbx_id in stored_orbs.items():
        if sbx_id in listed_by_id:
            sbx = listed_by_id[sbx_id]
        else:
            try:
                sbx = client.get(sbx_id)
            except APIError:
                continue
        if sbx.status not in TERMINAL_STATUSES:
            reconciled[orb_id] = sbx.id
            states[orb_id] = sbx.status
            teams[orb_id] = sbx.team_id or store.get_orb_team(orb_id)

    for orb_id, items in by_orb.items():
        items.sort(key=lambda s: _aware_utc(s.created_at), reverse=True)
        reconciled[orb_id] = items[0].id
        states[orb_id] = items[0].status
        teams[orb_id] = items[0].team_id or team_id
        for extra in items[1:]:
            log_fn(f"Deleting duplicate active sandbox {extra.id} for {orb_id}")
            _safe_delete_sandbox(client, extra.id)

    store.replace_orb_sandboxes(reconciled, states, teams)
    return reconciled


def list_sandboxes_for_orb(
    client: SandboxClient,
    orb_id: str,
    *,
    team_id: str | None = None,
) -> tuple[list[Sandbox], list[Sandbox]]:
    """Return `(active, terminated)` sandboxes for `orb_id`, each sorted newest-first."""
    found: list[Sandbox] = []
    seen_ids: set[str] = set()
    seen_cursors: set[str] = set()
    cursor: str | None = None
    target_label = orb_id_label(orb_id)

    while True:
        page = client.list(
            team_id=sdk_team_param(team_id),
            labels=[target_label],
            per_page=100,
            cursor=cursor,
        )
        for sbx in page.sandboxes:
            if target_label in sbx.labels and sbx.id not in seen_ids:
                seen_ids.add(sbx.id)
                found.append(sbx)
        if not page.has_next or not page.next_cursor or page.next_cursor in seen_cursors:
            break
        seen_cursors.add(page.next_cursor)
        cursor = page.next_cursor

    found.sort(key=lambda s: _aware_utc(s.created_at), reverse=True)
    active = [s for s in found if s.status not in TERMINAL_STATUSES]
    terminated = [s for s in found if s.status in TERMINAL_STATUSES]
    return active, terminated


def _resolve_existing_orb_sandbox(
    client: SandboxClient,
    store: SnapshotStore,
    orb_id: str,
    log: LogFn,
    *,
    team_id: str | None = None,
    authoritative_index: bool = False,
) -> tuple[Sandbox | None, list[Sandbox]]:
    cached_id = store.get_orb_sandbox(orb_id)
    effective_team = store.get_orb_team(orb_id) or team_id
    if cached_id:
        try:
            sbx = client.get(cached_id)
            if sbx.status not in TERMINAL_STATUSES:
                store.set_orb_sandbox(
                    orb_id, sbx.id, status=sbx.status, team_id=sbx.team_id or effective_team
                )
                return sbx, []
            store.remove_orb_sandbox(orb_id)
            return None, [sbx]
        except APIError as exc:
            if "HTTP 404" not in str(exc) and "not found" not in str(exc).lower():
                raise
            store.remove_orb_sandbox(orb_id)
            if authoritative_index:
                return None, []

    if authoritative_index:
        return None, []

    active, terminated = list_sandboxes_for_orb(client, orb_id, team_id=effective_team)
    for extra in active[1:]:
        log(f"Deleting duplicate active sandbox {extra.id} for {orb_id}")
        _safe_delete_sandbox(client, extra.id)

    if active:
        chosen = active[0]
        store.set_orb_sandbox(
            orb_id, chosen.id, status=chosen.status, team_id=chosen.team_id or effective_team
        )
        return chosen, terminated
    return None, terminated


def run_dispatch(
    job: DispatchJob,
    config: ProviderConfig,
    *,
    sandbox_client: SandboxClient | None = None,
    image_client: ImageClient | None = None,
    store: SnapshotStore | None = None,
    log_fn: LogFn = default_log,
    authoritative_index: bool = False,
    standby_claim_fn: StandbyClaimFn | None = None,
    project_standby_claim_fn: ProjectStandbyClaimFn | None = None,
    project_standby_touch_fn: ProjectStandbyTouchFn | None = None,
    on_snapshot_saved: SnapshotSavedFn | None = None,
    on_live_snapshot: LiveSnapshotFn | None = None,
    on_deferred_pause: DeferredPauseFn | None = None,
    on_cancel_deferred_pause: CancelDeferredPauseFn | None = None,
) -> None:
    """Execute one `spawn`, `pause`, or `delete` job against Prime Sandboxes."""
    deadline = time.monotonic() + config.dispatch_timeout_seconds

    if sandbox_client is None or image_client is None:
        _, tuned_sbx, tuned_img = create_tuned_clients(require_api_key=True)
        sandbox_client = sandbox_client or tuned_sbx
        image_client = image_client or tuned_img

    if store is None:
        store = SnapshotStore(config.state_dir)

    with orb_lock(config.state_dir, job.orb_id, timeout_seconds=_remaining(deadline)):
        if on_cancel_deferred_pause is not None:
            on_cancel_deferred_pause(job.orb_id)
        if job.operation == "spawn":
            _handle_spawn(
                job,
                config,
                sandbox_client,
                image_client,
                store,
                deadline,
                log_fn,
                authoritative_index=authoritative_index,
                standby_claim_fn=standby_claim_fn,
                project_standby_claim_fn=project_standby_claim_fn,
                project_standby_touch_fn=project_standby_touch_fn,
            )
        elif job.operation == "pause":
            _handle_pause(
                job,
                config,
                sandbox_client,
                store,
                deadline,
                log_fn,
                authoritative_index=authoritative_index,
                on_snapshot_saved=on_snapshot_saved,
                on_live_snapshot=on_live_snapshot,
                on_deferred_pause=on_deferred_pause,
            )
        elif job.operation == "delete":
            _handle_delete(job, config, sandbox_client, store, deadline, log_fn)
        else:
            raise ValueError(f"Unsupported operation: {job.operation!r}")


def _handle_spawn(
    job: DispatchJob,
    config: ProviderConfig,
    client: SandboxClient,
    image_client: ImageClient,
    store: SnapshotStore,
    deadline: float,
    log: LogFn,
    *,
    authoritative_index: bool = False,
    standby_claim_fn: StandbyClaimFn | None = None,
    project_standby_claim_fn: ProjectStandbyClaimFn | None = None,
    project_standby_touch_fn: ProjectStandbyTouchFn | None = None,
) -> None:
    spawn_started = time.monotonic()
    spec = config.resolve_spec(job)
    running_sandbox_id: str | None = None
    acquire_source = "unknown"
    terminated: list[Sandbox] = []
    resume_baseline_error: str | None = None

    # Fast speculative wake path: when local state knows this orb is PAUSED, fire POST /resume
    # immediately on ms 0 (skipping a preceding GET /sandbox/{id}) while prefetching gateway auth!
    cached_id, cached_state = store.get_orb_sandbox_with_state(job.orb_id)
    needs_reconcile = True
    if cached_id and cached_state == "PAUSED":
        needs_reconcile = False
        log(f"Speculatively resuming paused sandbox {cached_id} for {job.orb_id}")
        _prefetch_gateway_auth_async(client, cached_id)
        resumed = _speculative_resume_for_bootstrap(client, cached_id, deadline, log)
        if resumed is not None:
            running_sandbox_id = resumed.id
            acquire_source = "speculative-resume"
            resume_baseline_error = resumed.error_message
            store.set_orb_sandbox(
                job.orb_id,
                resumed.id,
                status="RUNNING",
                team_id=resumed.team_id or spec.team_id,
            )
        else:
            store.remove_orb_sandbox(job.orb_id)
            with contextlib.suppress(APIError):
                dead = client.get(cached_id)
                if dead.status in TERMINAL_STATUSES:
                    terminated.append(dead)
    elif cached_id and cached_state == "RUNNING":
        # Fast optimistic re-bootstrap path: skip GET /sandbox/{id} when local state knows this
        # orb is already RUNNING (e.g., retry or reconnect). Falls back on SandboxNotRunningError.
        try:
            boot_started = time.monotonic()
            _launch_bootstrap_when_ready(
                client,
                cached_id,
                job,
                config,
                deadline,
                log,
                fast_fail_if_dead=True,
                skip_bootstrap_update_check=True,
            )
            boot_ms = int((time.monotonic() - boot_started) * 1000)
            total_ms = int((time.monotonic() - spawn_started) * 1000)
            log(
                f"Spawn ready for {job.orb_id} on {cached_id} via optimistic-running "
                f"(acquire=0ms, bootstrap={boot_ms}ms, total={total_ms}ms)"
            )
            return
        except SandboxNotRunningError as exc:
            log(
                f"Optimistic RUNNING sandbox {cached_id} for {job.orb_id} was not running "
                f"({exc}); reconciling status"
            )

    if needs_reconcile:
        candidate, found_terminated = _resolve_existing_orb_sandbox(
            client,
            store,
            job.orb_id,
            log,
            team_id=spec.team_id,
            authoritative_index=authoritative_index,
        )
        terminated.extend(found_terminated)
        if candidate is not None:
            was_paused = candidate.status == "PAUSED"
            ensured = _ensure_existing_running(client, candidate, job.orb_id, deadline, log)
            if ensured is not None:
                running_sandbox_id = ensured.id
                acquire_source = "resume" if was_paused else "existing-running"
                resume_baseline_error = ensured.error_message if was_paused else None
                store.set_orb_sandbox(
                    job.orb_id,
                    ensured.id,
                    status="RUNNING",
                    team_id=ensured.team_id or spec.team_id,
                )
            else:
                store.remove_orb_sandbox(job.orb_id)
                terminated.insert(0, candidate)

    if running_sandbox_id is not None:
        acquire_ms = int((time.monotonic() - spawn_started) * 1000)
        boot_started = time.monotonic()
        try:
            _launch_bootstrap_when_ready(
                client,
                running_sandbox_id,
                job,
                config,
                deadline,
                log,
                retry_resume_baseline_error=(
                    resume_baseline_error
                    if acquire_source in ("speculative-resume", "resume")
                    else None
                ),
                resuming=acquire_source in ("speculative-resume", "resume"),
            )
        except SandboxNotRunningError as exc:
            if acquire_source not in ("speculative-resume", "resume"):
                raise
            log(
                f"Resumed sandbox {running_sandbox_id} for {job.orb_id} could not start "
                f"({exc}); falling back to checkpoint/image recovery"
            )
            store.remove_orb_sandbox(job.orb_id)
            with contextlib.suppress(APIError):
                dead = client.get(running_sandbox_id)
                if dead.status in TERMINAL_STATUSES:
                    terminated.append(dead)
        else:
            boot_ms = int((time.monotonic() - boot_started) * 1000)
            total_ms = int((time.monotonic() - spawn_started) * 1000)
            log(
                f"Spawn ready for {job.orb_id} on {running_sandbox_id} via {acquire_source} "
                f"(acquire={acquire_ms}ms, bootstrap={boot_ms}ms, total={total_ms}ms)"
            )
            return

    # New orb creation / standby claim loop (retries if an optimistic hot standby died while idle).
    while True:
        acquire_started = time.monotonic()
        sandbox_id, optimistic_running, acquire_source = _acquire_new_orb_sandbox(
            job=job,
            spec=spec,
            config=config,
            client=client,
            image_client=image_client,
            store=store,
            terminated=terminated,
            deadline=deadline,
            log=log,
            standby_claim_fn=standby_claim_fn,
            project_standby_claim_fn=project_standby_claim_fn,
            project_standby_touch_fn=project_standby_touch_fn,
        )
        acquire_ms = int((time.monotonic() - acquire_started) * 1000)
        resuming_standby = acquire_source in ("paused-standby", "paused-project-standby")
        skip_bootstrap_update_check = optimistic_running or acquire_source in (
            "paused-standby",
            "paused-project-standby",
            "warm-template",
            "project-snapshot-memory",
        )
        try:
            boot_started = time.monotonic()
            _launch_bootstrap_when_ready(
                client,
                sandbox_id,
                job,
                config,
                deadline,
                log,
                fast_fail_if_dead=optimistic_running,
                resuming=resuming_standby,
                skip_bootstrap_update_check=skip_bootstrap_update_check,
            )
            boot_ms = int((time.monotonic() - boot_started) * 1000)
            total_ms = int((time.monotonic() - spawn_started) * 1000)
            store.set_orb_sandbox(
                job.orb_id, sandbox_id, status="RUNNING", team_id=spec.team_id
            )
            log(
                f"Spawn ready for {job.orb_id} on {sandbox_id} via {acquire_source} "
                f"(acquire={acquire_ms}ms, bootstrap={boot_ms}ms, total={total_ms}ms)"
            )
            return
        except SandboxNotRunningError as exc:
            if not (optimistic_running or resuming_standby):
                raise
            prefix = "Optimistic standby sandbox" if optimistic_running else "Standby sandbox"
            log(f"{prefix} {sandbox_id} was no longer running ({exc}); falling back")
            _safe_delete_sandbox(client, sandbox_id)


def _speculative_resume_for_bootstrap(
    client: SandboxClient,
    sandbox_id: str,
    deadline: float,
    log: LogFn,
) -> Sandbox | None:
    """Send `POST /sandbox/{id}/resume` without a prior `GET`, returning immediately when
    gateway auth is already cached so bootstrap hits the HTTP/2 gateway directly instead of
    waiting on serialized `GET /sandbox/{id}` control-plane polls."""
    try:
        accepted = client.resume(sandbox_id)
    except APIError as exc:
        msg = str(exc)
        if "HTTP 404" in msg or "not found" in msg.lower():
            return None
        try:
            current = client.get(sandbox_id)
        except APIError:
            return None
        if current.status == "RUNNING":
            return current
        if current.status in TERMINAL_STATUSES:
            return None
        if current.status in ("PENDING", "PROVISIONING"):
            return _await_new_sandbox_for_bootstrap(client, current, deadline)
        try:
            accepted = _request_resume_with_retry(client, current.id, deadline)
        except (APIError, SandboxNotRunningError):
            return None

    if accepted.status == "RUNNING":
        return accepted
    if _can_resume_gateway_direct(client, sandbox_id):
        return accepted
    try:
        return _await_resumed_sandbox(client, sandbox_id, accepted.error_message, deadline, log)
    except SandboxNotRunningError as exc:
        log(
            f"Paused sandbox {sandbox_id} could not resume ({exc}); "
            "falling back to checkpoint/image recovery"
        )
        return None


def _ensure_existing_running(
    client: SandboxClient,
    sandbox: Sandbox,
    orb_id: str,
    deadline: float,
    log: LogFn,
) -> Sandbox | None:
    """Resume or wait on an existing sandbox; return None only if its node died irrecoverably."""
    if sandbox.status == "PAUSED":
        log(f"Resuming paused sandbox {sandbox.id} for {orb_id}")
        _prefetch_gateway_auth_async(client, sandbox.id)
        try:
            accepted = _request_resume_with_retry(client, sandbox.id, deadline)
            if accepted.status == "RUNNING" or _can_resume_gateway_direct(client, sandbox.id):
                return accepted
            return _await_resumed_sandbox(
                client, sandbox.id, accepted.error_message, deadline, log
            )
        except SandboxNotRunningError as exc:
            log(
                f"Paused sandbox {sandbox.id} could not resume ({exc}); "
                "falling back to checkpoint/image recovery"
            )
            return None
    if sandbox.status in ("PENDING", "PROVISIONING"):
        log(f"Waiting for in-flight sandbox {sandbox.id} ({sandbox.status})")
        return _await_new_sandbox_for_bootstrap(client, sandbox, deadline)
    return sandbox


def _poll_until_running(
    client: SandboxClient,
    initial: Sandbox,
    deadline: float,
) -> Sandbox:
    """Poll tightly until `initial` reaches RUNNING (0 extra polls if already RUNNING)."""
    if initial.status == "RUNNING":
        return initial

    _prefetch_gateway_auth_async(client, initial.id)
    started = time.monotonic()
    while True:
        remaining = _remaining(deadline)
        current = client.get(initial.id)
        if current.status == "RUNNING":
            return current
        if current.status in TERMINAL_STATUSES:
            raise SandboxNotRunningError(
                initial.id,
                message=(
                    f"Sandbox entered {current.status} before reaching RUNNING: "
                    f"{current.error_message or current.termination_reason or 'no details'}"
                ),
            )
        delay = (
            5.0
            if _is_waiting_for_image_build(current)
            else _fast_poll_delay(time.monotonic() - started)
        )
        time.sleep(min(delay, remaining))


def _resume_until_running(
    client: SandboxClient,
    sandbox: Sandbox,
    deadline: float,
    log: LogFn,
) -> Sandbox:
    accepted = _request_resume_with_retry(client, sandbox.id, deadline)
    if accepted.status == "RUNNING":
        return accepted
    return _await_resumed_sandbox(client, sandbox.id, accepted.error_message, deadline, log)


def _await_resumed_sandbox(
    client: SandboxClient,
    sandbox_id: str,
    baseline_error: str | None,
    deadline: float,
    log: LogFn,
) -> Sandbox:
    retried_after_node_error = False
    started = time.monotonic()
    while True:
        remaining = _remaining(deadline)
        current = client.get(sandbox_id)
        if current.status == "RUNNING":
            return current
        if current.status in TERMINAL_STATUSES:
            raise SandboxNotRunningError(
                sandbox_id,
                message=(
                    f"Sandbox entered {current.status} during resume: "
                    f"{current.error_message or current.termination_reason or 'no details'}"
                ),
            )
        if (
            current.status == "PAUSED"
            and current.error_message
            and current.error_message != baseline_error
        ):
            if not retried_after_node_error:
                retried_after_node_error = True
                log(f"Resume reported error ({current.error_message}); retrying once")
                accepted_retry = _request_resume_with_retry(client, sandbox_id, deadline)
                if accepted_retry.status == "RUNNING":
                    return accepted_retry
                baseline_error = accepted_retry.error_message
            else:
                raise RuntimeError(
                    f"Failed to resume paused sandbox {sandbox_id}: {current.error_message}"
                )
        time.sleep(min(_fast_poll_delay(time.monotonic() - started), remaining))


def _request_resume_with_retry(
    client: SandboxClient, sandbox_id: str, deadline: float
) -> Sandbox:
    delay = 0.25
    for attempt in range(6):
        try:
            return client.resume(sandbox_id)
        except APIError as exc:
            msg = str(exc)
            is_conflict_or_5xx = any(
                code in msg for code in ("HTTP 409", "HTTP 500", "HTTP 502", "HTTP 503", "HTTP 504")
            )
            if not is_conflict_or_5xx or attempt == 5:
                raise
            remaining = _remaining(deadline)
            time.sleep(min(delay, remaining))
            delay = min(delay * 2.0, 2.0)
    raise AssertionError("unreachable")


def _get_durable_checkpoint_id(client: SandboxClient, checkpoint_id: str) -> str | None:
    try:
        ckpt = client.get_checkpoint(checkpoint_id)
    except APIError:
        return None
    if ckpt.state == "DURABLE" and ckpt.merge != "failed":
        return ckpt.id
    return None


def _find_orb_recovery_checkpoint(
    client: SandboxClient,
    store: SnapshotStore,
    orb_id: str,
    terminated: list[Sandbox],
    *,
    team_id: str | None = None,
) -> str | None:
    recorded = store.get_orb_checkpoint(orb_id)
    if recorded:
        durable = _get_durable_checkpoint_id(client, recorded)
        if durable:
            return durable
        store.remove_orb_checkpoint(orb_id)

    for past in terminated:
        try:
            checkpoints = client.list_all_checkpoints(
                team_id=sdk_team_param(past.team_id or team_id),
                sandbox_id=past.id,
                states=["DURABLE"],
            )
        except APIError:
            continue
        if checkpoints:
            return checkpoints[-1].id
    return None


def _build_create_request(
    *,
    orb_id: str,
    orb_type: str | None,
    spec: OrbSpec,
    generation: int,
    docker_image: str | None = None,
    checkpoint_id: str | None = None,
    restore_memory: bool = False,
) -> CreateSandboxRequest:
    mode_tag = "mem" if restore_memory else "disk"
    source_tag = f"ckpt:{mode_tag}:{checkpoint_id}" if checkpoint_id else f"img:{docker_image}"
    metadata_kwargs = dict(
        name=orb_id,
        timeout_minutes=spec.timeout_minutes,
        idle_timeout_minutes=spec.idle_timeout_minutes,
        region=spec.region,
        team_id=spec.team_id,
        network_allowlist=spec.network_allowlist,
        network_denylist=spec.network_denylist,
        labels=orb_labels(orb_id, orb_type),
        idempotency_key=_deterministic_idempotency_key(orb_id, generation, source_tag),
    )
    if checkpoint_id is not None and restore_memory:
        return CreateSandboxRequest(
            checkpoint_id=checkpoint_id,
            restore_memory=True,
            **metadata_kwargs,
        )
    shape_kwargs = dict(
        cpu_cores=spec.cpu_cores,
        memory_gb=spec.memory_gb,
        gpu_count=spec.gpu_count,
        gpu_type=spec.gpu_type,
    )
    if checkpoint_id is not None:
        return CreateSandboxRequest(
            checkpoint_id=checkpoint_id,
            **shape_kwargs,
            **metadata_kwargs,
        )
    return CreateSandboxRequest(
        docker_image=docker_image,
        arch=spec.arch,
        disk_size_gb=spec.disk_size_gb,
        **shape_kwargs,
        **metadata_kwargs,
    )


def _acquire_new_orb_sandbox(
    *,
    job: DispatchJob,
    spec: OrbSpec,
    config: ProviderConfig,
    client: SandboxClient,
    image_client: ImageClient,
    store: SnapshotStore,
    terminated: list[Sandbox],
    deadline: float,
    log: LogFn,
    standby_claim_fn: StandbyClaimFn | None = None,
    project_standby_claim_fn: ProjectStandbyClaimFn | None = None,
    project_standby_touch_fn: ProjectStandbyTouchFn | None = None,
) -> tuple[str, bool, str]:
    """Return `(sandbox_id, optimistic_running, source_name)` for a newly acquired orb VM."""
    generation = len(terminated)

    # 1. Recover this orb's disk if a previous sandbox was checkpointed (GPU pause or lost node).
    recovery_ckpt = _find_orb_recovery_checkpoint(
        client, store, job.orb_id, terminated, team_id=spec.team_id
    )
    if recovery_ckpt:
        log(f"Restoring {job.orb_id} from orb checkpoint {recovery_ckpt}")
        try:
            created = client.create(
                _build_create_request(
                    orb_id=job.orb_id,
                    orb_type=job.orb_type,
                    spec=spec,
                    generation=generation,
                    checkpoint_id=recovery_ckpt,
                )
            )
            return (
                _await_new_sandbox_for_bootstrap(client, created, deadline).id,
                False,
                "checkpoint-recovery",
            )
        except APIError as exc:
            log(f"Orb checkpoint {recovery_ckpt} restore failed ({exc}); falling back")
            store.remove_orb_checkpoint(job.orb_id)

    # 2. Boot from shared Amp project snapshot (ORB_SNAPSHOT_ID) when available.
    if config.snapshots_enabled and job.orb_snapshot_id:
        mapped_ckpt, snap_mode = store.get_project_snapshot_entry(
            job.orb_snapshot_id, team_id=spec.team_id
        )
        if mapped_ckpt:
            if project_standby_touch_fn is not None and spec.gpu_count == 0:
                project_standby_touch_fn(job.orb_snapshot_id, spec)

            # 2a. Claim a pre-placed standby VM already booted from this exact project snapshot!
            if project_standby_claim_fn is not None and spec.gpu_count == 0:
                claimed_proj = project_standby_claim_fn(
                    job.orb_snapshot_id, spec, deadline, log
                )
                if claimed_proj is not None:
                    sid, opt = claimed_proj
                    kind = "hot-project-standby" if opt else "paused-project-standby"
                    return sid, opt, kind

            # 2b. If pause returned asynchronously before checkpoint upload finished, wait now.
            if snap_mode == "uploading":
                try:
                    durable = client.wait_for_checkpoint(
                        mapped_ckpt, timeout_seconds=_remaining(deadline, floor=5.0)
                    )
                    mapped_ckpt = durable.id
                    snap_mode = "disk"
                    store.set_project_snapshot(
                        job.orb_snapshot_id,
                        mapped_ckpt,
                        mode="disk",
                        team_id=spec.team_id,
                    )
                except (APIError, RuntimeError, TimeoutError) as exc:
                    log(
                        f"Project snapshot {job.orb_snapshot_id} upload did not complete ({exc}); "
                        "falling back to base image"
                    )
                    store.remove_project_snapshot(job.orb_snapshot_id, team_id=spec.team_id)
                    mapped_ckpt = None

        if mapped_ckpt:
            use_memory = snap_mode == snapshot_memory_mode(spec) and spec.gpu_count == 0
            kind_desc = "memory-promoted" if use_memory else "disk"
            log(
                f"Creating {job.orb_id} from {kind_desc} project snapshot "
                f"{job.orb_snapshot_id} (checkpoint {mapped_ckpt})"
            )
            try:
                created = client.create(
                    _build_create_request(
                        orb_id=job.orb_id,
                        orb_type=job.orb_type,
                        spec=spec,
                        generation=generation,
                        checkpoint_id=mapped_ckpt,
                        restore_memory=use_memory,
                    )
                )
                src = "project-snapshot-memory" if use_memory else "project-snapshot-disk"
                return _await_new_sandbox_for_bootstrap(client, created, deadline).id, False, src
            except APIError as exc:
                log(
                    f"Project snapshot {job.orb_snapshot_id} restore failed ({exc}); "
                    "pruning and falling back"
                )
                store.remove_project_snapshot(job.orb_snapshot_id, team_id=spec.team_id)

    resolved_image = resolve_prime_image(
        spec.image, image_client, deadline=deadline, team_id=spec.team_id
    )

    # 3. Claim a pre-placed RUNNING/PAUSED VM from the daemon's base standby pool.
    if standby_claim_fn is not None and spec.gpu_count == 0:
        claimed = standby_claim_fn(resolved_image, spec, deadline, log)
        if claimed is not None:
            sid, opt = claimed
            return sid, opt, ("hot-standby" if opt else "paused-standby")

    # 4. Fork from a pre-booted warm memory checkpoint (`restore_memory=True`) when available.
    if config.warm_template_enabled and spec.gpu_count == 0:
        tmpl_key = warm_template_key(resolved_image, spec)
        warm_ckpt = store.get_warm_template(tmpl_key)
        if warm_ckpt:
            log(f"Forking {job.orb_id} from warm memory checkpoint {warm_ckpt}")
            try:
                created = client.create(
                    _build_create_request(
                        orb_id=job.orb_id,
                        orb_type=job.orb_type,
                        spec=spec,
                        generation=generation,
                        checkpoint_id=warm_ckpt,
                        restore_memory=True,
                    )
                )
                return (
                    _await_new_sandbox_for_bootstrap(client, created, deadline).id,
                    False,
                    "warm-template",
                )
            except APIError as exc:
                log(
                    f"Warm memory checkpoint {warm_ckpt} fork failed ({exc}); "
                    "pruning and cold-booting from image"
                )
                store.remove_warm_template(tmpl_key)

    # 5. Cold boot from resolved Prime/Docker Hub image.
    log(
        f"Creating {job.orb_id} from image {resolved_image} "
        f"({spec.cpu_cores:g} vCPU, {spec.memory_gb:g} GiB RAM, {spec.disk_size_gb:g} GiB disk)"
    )
    created = client.create(
        _build_create_request(
            orb_id=job.orb_id,
            orb_type=job.orb_type,
            spec=spec,
            generation=generation,
            docker_image=resolved_image,
        )
    )
    return _await_new_sandbox_for_bootstrap(client, created, deadline).id, False, "cold-image"


def _execute_when_gateway_ready(
    client: SandboxClient,
    sandbox_id: str,
    script: str,
    *,
    envs: dict[str, str] | None,
    user: str | None,
    deadline: float,
    action_label: str,
    fast_fail_if_dead: bool = False,
    resuming: bool = False,
    retry_resume_baseline_error: str | None = None,
    log: LogFn | None = None,
) -> CommandResponse:
    """Run `script` as soon as the guest gateway registers, without a throwaway echo RPC."""
    started = time.monotonic()
    last_error: BaseException | None = None
    attempt = 0
    next_status_check = started + 2.5
    retried_resume_after_node_error = False
    baseline_error = retry_resume_baseline_error

    while True:
        remaining = _remaining(deadline)
        cmd_timeout = max(5, min(30, int(remaining)))
        try:
            result = client.execute_command(
                sandbox_id,
                script,
                working_dir="/",
                env=envs,
                timeout=cmd_timeout,
                user=user,
            )
            if result.exit_code != 0:
                detail = (result.stderr or result.stdout).strip()
                raise RuntimeError(
                    f"{action_label} failed in sandbox {sandbox_id} "
                    f"(exit {result.exit_code}): {detail}"
                )
            return result
        except BaseException as exc:
            if not _is_retryable_bootstrap_error(exc):
                raise
            last_error = exc
            attempt += 1
            now = time.monotonic()
            if (deadline - now) <= 0.25:
                break
            exc_lower = str(exc).lower()
            is_auth_err = any(
                marker in exc_lower
                for marker in ("unauthenticated", "401", "unauthorized", "invalid token")
            )
            is_placement_wait = (
                "being placed on a node" in exc_lower
                or "no longer present on its node" in exc_lower
                or (resuming and "sandbox is paused" in exc_lower)
            )
            if is_auth_err:
                _invalidate_gateway_auth(client, sandbox_id)

            should_check_status = fast_fail_if_dead or (
                attempt >= 2 and (not is_placement_wait or now >= next_status_check)
            )
            if should_check_status:
                if not is_auth_err and not is_placement_wait and attempt >= 4:
                    _invalidate_gateway_auth(client, sandbox_id)
                next_status_check = now + 2.5
                try:
                    sbx = client.get(sandbox_id)
                except APIError as get_exc:
                    if fast_fail_if_dead and (
                        "HTTP 404" in str(get_exc) or "not found" in str(get_exc).lower()
                    ):
                        raise SandboxNotRunningError(
                            sandbox_id, message="Standby sandbox no longer exists"
                        ) from exc
                else:
                    if sbx.status in TERMINAL_STATUSES or (
                        fast_fail_if_dead and sbx.status != "RUNNING"
                    ):
                        raise SandboxNotRunningError(
                            sandbox_id,
                            message=(
                                f"Sandbox entered {sbx.status} before {action_label}: "
                                f"{sbx.error_message or sbx.termination_reason or 'no details'}"
                            ),
                        ) from exc
                    if (
                        resuming
                        and sbx.status == "PAUSED"
                        and sbx.error_message
                        and sbx.error_message != baseline_error
                    ):
                        if not retried_resume_after_node_error:
                            retried_resume_after_node_error = True
                            if log is not None:
                                log(
                                    f"Resume reported error ({sbx.error_message}); retrying once"
                                )
                            accepted_retry = _request_resume_with_retry(
                                client, sandbox_id, deadline
                            )
                            baseline_error = accepted_retry.error_message
                            next_status_check = time.monotonic() + 2.5
                            continue
                        raise RuntimeError(
                            f"Failed to resume paused sandbox {sandbox_id}: {sbx.error_message}"
                        ) from exc
                    if _is_waiting_for_image_build(sbx):
                        time.sleep(min(5.0, _remaining(deadline)))
                        continue
            delay = (
                0.05
                if is_placement_wait and (now - started) < 3.0
                else (
                    0.1
                    if is_placement_wait and (now - started) < 8.0
                    else _fast_poll_delay(now - started)
                )
            )
            time.sleep(min(delay, _remaining(deadline)))

    assert last_error is not None
    raise last_error


def _launch_bootstrap_when_ready(
    client: SandboxClient,
    sandbox_id: str,
    job: DispatchJob,
    config: ProviderConfig,
    deadline: float,
    log: LogFn,
    *,
    fast_fail_if_dead: bool = False,
    resuming: bool = False,
    retry_resume_baseline_error: str | None = None,
    skip_bootstrap_update_check: bool = False,
) -> None:
    assert job.orb_token is not None
    envs: dict[str, str] = {"ORB_TOKEN": job.orb_token}
    if job.amp_url:
        envs["AMP_URL"] = job.amp_url
    if skip_bootstrap_update_check:
        envs["PRIME_ORB_SKIP_BOOTSTRAP_UPDATE"] = "1"

    _execute_when_gateway_ready(
        client,
        sandbox_id,
        BOOTSTRAP_SCRIPT,
        envs=envs,
        user=config.orb_user,
        deadline=deadline,
        action_label="`amp orb bootstrap`",
        fast_fail_if_dead=fast_fail_if_dead,
        resuming=resuming,
        retry_resume_baseline_error=retry_resume_baseline_error,
        log=log,
    )
    log(f"Started `amp orb bootstrap` in sandbox {sandbox_id}")


def _parse_prefixed_float(stdout: str, prefix: str) -> float | None:
    for raw_line in stdout.splitlines():
        line = raw_line.strip()
        if line.startswith(prefix):
            try:
                val = float(line[len(prefix) :].strip())
            except ValueError:
                continue
            if val > 0:
                return val
    return None


def parse_actor_rtt_ms(stdout: str) -> float | None:
    """Extract `AMP_ACTOR_RTT_MS=<ms>` or `AMP_RTT_SAMPLE <tls> <ttfb>` origin RTT in ms."""
    direct = _parse_prefixed_float(stdout, "AMP_ACTOR_RTT_MS=")
    if direct is not None:
        return direct
    best: float | None = None
    for raw_line in stdout.splitlines():
        parts = raw_line.strip().split()
        if len(parts) == 3 and parts[0] == "AMP_RTT_SAMPLE":
            try:
                tls_s = float(parts[1])
                ttfb_s = float(parts[2])
            except ValueError:
                continue
            if ttfb_s > 0 and ttfb_s > tls_s >= 0:
                sample_ms = (ttfb_s - tls_s) * 1000.0
                if best is None or sample_ms < best:
                    best = sample_ms
    return best


def parse_aborted_actor_rtt_ms(stdout: str) -> float | None:
    """Extract `AMP_ACTOR_RTT_ABORT_MS=<ms>` emitted when a candidate exceeds target RTT."""
    return _parse_prefixed_float(stdout, "AMP_ACTOR_RTT_ABORT_MS=")


def _race_low_rtt_candidates(
    client: SandboxClient,
    request_factory: Callable[[int], CreateSandboxRequest],
    *,
    initial_sandbox: Sandbox,
    initial_rtt_ms: float,
    config: ProviderConfig,
    deadline: float,
    log: LogFn,
) -> tuple[Sandbox, float]:
    """Race `placement_candidates - 1` parallel VMs to find a cluster closer to Amp's US origin.

    Every non-winning sandbox (including `initial_sandbox` if beaten) is deleted immediately.
    """
    best_sbx = initial_sandbox
    best_rtt = initial_rtt_ms
    fanout = config.placement_candidates - 1
    if fanout <= 0 or best_rtt <= config.target_rtt_ms or (deadline - time.monotonic()) <= 35.0:
        return best_sbx, best_rtt

    batch_indices = list(range(1, 1 + fanout))
    log(
        f"Candidate VM {best_sbx.id} landed in high-RTT cluster "
        f"({best_rtt:.0f}ms > {config.target_rtt_ms:.0f}ms to Amp); "
        f"racing {fanout} parallel candidates for lower-RTT placement ..."
    )

    def _probe_one(idx: int) -> tuple[Sandbox, float | None] | None:
        try:
            cand = client.create(request_factory(idx))
        except Exception:
            return None
        try:
            probe_deadline = min(deadline - 10.0, time.monotonic() + 45.0)
            running = _await_new_sandbox_for_bootstrap(client, cand, probe_deadline)
            res = _execute_when_gateway_ready(
                client,
                running.id,
                ACTOR_RTT_PROBE_SCRIPT,
                envs=None,
                user=config.orb_user,
                deadline=probe_deadline,
                action_label="actor RTT probe",
            )
            return running, parse_actor_rtt_ms(res.stdout)
        except Exception:
            _safe_delete_sandbox(client, cand.id)
            return None

    with ThreadPoolExecutor(
        max_workers=fanout, thread_name_prefix="prime-rtt-place"
    ) as pool:
        probed = list(pool.map(_probe_one, batch_indices))

    for item in probed:
        if item is None:
            continue
        cand, cand_rtt = item
        if cand_rtt is not None and cand_rtt < best_rtt:
            _safe_delete_sandbox(client, best_sbx.id)
            best_sbx = cand
            best_rtt = cand_rtt
        else:
            _safe_delete_sandbox(client, cand.id)

    return best_sbx, best_rtt


def _prepare_low_rtt_sandbox(
    client: SandboxClient,
    request_factory: Callable[[int], CreateSandboxRequest],
    *,
    config: ProviderConfig,
    script: str,
    base_envs: dict[str, str] | None,
    enable_hedging: bool,
    deadline: float,
    action_label: str,
    log: LogFn,
) -> tuple[Sandbox, float | None]:
    """Create and prepare a VM, racing parallel candidates when live placement has high RTT.

    Prime's scheduler places each newly created or memory-forked VM independently across global
    clusters (~35ms US vs ~115-130ms EU vs ~155-200ms APAC to `ampcode.com/actors`), while an
    already-placed standby VM stays on its node when claimed by a thread. Hedging standby
    placement off the dispatch critical path saves ~3-5s across Amp's ~28 sequential bootstrap
    WebSocket RPCs without adding any cost when the initial VM lands in the US (`<= target_rtt_ms`).
    """
    created_0 = client.create(request_factory(0))
    can_race = (
        enable_hedging
        and config.placement_candidates > 1
        and (deadline - time.monotonic()) > 45.0
    )
    first_envs: dict[str, str] | None
    if can_race:
        first_envs = {
            **(base_envs or {}),
            "PRIME_ORB_ABORT_ABOVE_RTT_MS": f"{config.target_rtt_ms:g}",
        }
    else:
        first_envs = dict(base_envs) if base_envs is not None else None

    try:
        running_0 = _await_new_sandbox_for_bootstrap(client, created_0, deadline)
        res_0 = _execute_when_gateway_ready(
            client,
            running_0.id,
            script,
            envs=first_envs,
            user=config.orb_user,
            deadline=deadline,
            action_label=action_label,
        )
    except BaseException:
        _safe_delete_sandbox(client, created_0.id)
        raise

    aborted_rtt = parse_aborted_actor_rtt_ms(res_0.stdout)
    if aborted_rtt is None:
        ok_rtt = parse_actor_rtt_ms(res_0.stdout)
        if ok_rtt is not None:
            log(f"Selected low-RTT VM {running_0.id} ({ok_rtt:.0f}ms RTT to Amp)")
        return running_0, ok_rtt

    best_sbx = running_0
    try:
        best_sbx, best_rtt = _race_low_rtt_candidates(
            client,
            request_factory,
            initial_sandbox=running_0,
            initial_rtt_ms=aborted_rtt,
            config=config,
            deadline=deadline,
            log=log,
        )
        log(
            f"Selected lowest-RTT VM {best_sbx.id} ({best_rtt:.0f}ms RTT to Amp); "
            f"running {action_label} ..."
        )
        _execute_when_gateway_ready(
            client,
            best_sbx.id,
            script,
            envs=base_envs,
            user=config.orb_user,
            deadline=deadline,
            action_label=action_label,
        )
        return best_sbx, best_rtt
    except BaseException:
        _safe_delete_sandbox(client, best_sbx.id)
        raise


def build_warm_template(
    config: ProviderConfig,
    *,
    sandbox_client: SandboxClient,
    image_client: ImageClient,
    orb_type: str | None = None,
    update_amp_cli: bool = True,
    timeout_seconds: float = 600.0,
    log_fn: LogFn = default_log,
    keep_standby_label: str | None = None,
) -> tuple[str, str]:
    """Boot a clean low-RTT orb VM, prewarm `amp` in guest RAM, and store its pause checkpoint."""
    deadline = time.monotonic() + timeout_seconds
    synthetic_job = DispatchJob(
        operation="spawn",
        orb_id="amp-warm-template",
        orb_token="unused",
        orb_type=orb_type,
    )
    spec = config.resolve_spec(synthetic_job)
    if spec.gpu_count > 0:
        raise ValueError(
            "GPU orb types cannot build memory-fork templates (Prime cannot pause GPUs)"
        )

    resolved_image = resolve_prime_image(
        spec.image, image_client, deadline=deadline, team_id=spec.team_id
    )
    key = warm_template_key(resolved_image, spec)
    store = SnapshotStore(config.state_dir)

    ts = int(time.time())
    log_fn(
        f"Booting clean template VM ({spec.cpu_cores:g} vCPU, {spec.memory_gb:g} GiB RAM, "
        f"{spec.disk_size_gb:g} GiB disk, scope={scope_label(spec.team_id)}) "
        f"from {resolved_image} ..."
    )
    adopt_standby = keep_standby_label is not None
    template_spec = (
        spec if adopt_standby else replace(spec, timeout_minutes=30, idle_timeout_minutes=None)
    )
    labels = ["amp-orb-standby", keep_standby_label] if adopt_standby else [ORB_TEMPLATE_LABEL]

    def _make_template_req(idx: int) -> CreateSandboxRequest:
        suffix = "" if idx == 0 else f"-{idx}"
        base_name = f"amp-orb-standby-{ts}" if adopt_standby else f"amp-orb-template-{ts}"
        return CreateSandboxRequest(
            name=f"{base_name}{suffix}",
            docker_image=resolved_image,
            arch=template_spec.arch,
            cpu_cores=template_spec.cpu_cores,
            memory_gb=template_spec.memory_gb,
            disk_size_gb=template_spec.disk_size_gb,
            timeout_minutes=template_spec.timeout_minutes,
            idle_timeout_minutes=template_spec.idle_timeout_minutes,
            region=template_spec.region,
            team_id=template_spec.team_id,
            network_allowlist=template_spec.network_allowlist if adopt_standby else None,
            network_denylist=template_spec.network_denylist if adopt_standby else None,
            labels=labels,
        )

    created, _ = _prepare_low_rtt_sandbox(
        sandbox_client,
        _make_template_req,
        config=config,
        script=TEMPLATE_PREWARM_SCRIPT,
        base_envs={"PRIME_ORB_UPDATE_AMP": "1" if update_amp_cli else "0"},
        enable_hedging=adopt_standby,
        deadline=deadline,
        action_label="template prewarm",
        log=log_fn,
    )
    succeeded = False
    try:
        log_fn(f"Freezing memory checkpoint on template VM {created.id} ...")
        paused = sandbox_client.pause(created.id)
        _poll_until_paused(sandbox_client, created.id, paused.error_message, deadline)
        durable = sandbox_client.wait_for_checkpoint(
            paused.checkpoint_id, timeout_seconds=_remaining(deadline, floor=5.0)
        )
        succeeded = True
    finally:
        if not (adopt_standby and succeeded):
            with contextlib.suppress(APIError):
                sandbox_client.delete(created.id)

    previous_ckpt = store.set_warm_template(key, durable.id)
    if previous_ckpt and previous_ckpt != durable.id and (
        previous_ckpt not in store.referenced_checkpoint_ids()
    ):
        _safe_delete_checkpoint(sandbox_client, previous_ckpt, deadline)

    if adopt_standby and succeeded:
        existing_standbys = store.get_standby_ids(key)
        store.set_standby_ids(key, [*existing_standbys, created.id])
        log_fn(f"Saved warm memory checkpoint {durable.id} and seeded standby {created.id}")
    else:
        log_fn(f"Saved warm memory checkpoint {durable.id} for {key}")
    return key, durable.id


def _poll_until_paused(
    client: SandboxClient,
    sandbox_id: str,
    prior_error: str | None,
    deadline: float,
) -> None:
    started = time.monotonic()
    while True:
        remaining = _remaining(deadline)
        current = client.get(sandbox_id)
        if current.status == "PAUSED":
            return
        if current.status in TERMINAL_STATUSES:
            raise RuntimeError(
                f"Sandbox {sandbox_id} entered {current.status} while pausing: "
                f"{current.error_message or current.termination_reason or 'no details'}"
            )
        if (
            current.status == "RUNNING"
            and current.error_message
            and current.error_message != prior_error
        ):
            raise RuntimeError(f"Pause failed for sandbox {sandbox_id}: {current.error_message}")
        time.sleep(min(_fast_poll_delay(time.monotonic() - started), remaining))


def _record_project_snapshot_from_checkpoint(
    *,
    orb_snapshot_id: str,
    checkpoint_id: str,
    sandbox: Sandbox | None,
    snap_spec: OrbSpec | None = None,
    effective_team: str | None = None,
    config: ProviderConfig,
    client: SandboxClient,
    store: SnapshotStore,
    deadline: float,
    log: LogFn,
    on_snapshot_saved: SnapshotSavedFn | None,
) -> None:
    if effective_team is None:
        effective_team = (
            (sandbox.team_id if sandbox is not None else None)
            or (store.get_orb_team(sandbox.name) if sandbox is not None else None)
            or config.default_spec.team_id
        )
    if snap_spec is None:
        if sandbox is not None:
            snap_spec = replace(
                config.default_spec,
                cpu_cores=sandbox.cpu_cores,
                memory_gb=sandbox.memory_gb,
                disk_size_gb=sandbox.disk_size_gb,
                gpu_count=sandbox.gpu_count,
                gpu_type=sandbox.gpu_type,
                region=sandbox.region,
                team_id=effective_team,
            )
        else:
            snap_spec = replace(config.default_spec, team_id=effective_team)
    is_cpu = snap_spec.gpu_count == 0
    existing_ckpt, existing_mode = store.get_project_snapshot_entry(
        orb_snapshot_id, team_id=effective_team
    )
    if existing_ckpt and existing_mode != "uploading" and _get_durable_checkpoint_id(
        client, existing_ckpt
    ):
        if existing_mode == "disk" and on_snapshot_saved is not None and is_cpu:
            on_snapshot_saved(orb_snapshot_id, existing_ckpt, snap_spec)
        return

    # Under DispatchDaemon (`on_snapshot_saved` provided), return from `pause` immediately
    # so Amp's mid-setup `pause -> spawn` cycle never stalls on object-storage upload!
    if on_snapshot_saved is not None and is_cpu:
        previous = store.set_project_snapshot(
            orb_snapshot_id, checkpoint_id, mode="uploading", team_id=effective_team
        )
        if (
            previous
            and previous != checkpoint_id
            and previous not in store.referenced_checkpoint_ids()
        ):
            _safe_delete_checkpoint(client, previous, deadline)
        log(
            f"Queued async finalize & memory promotion for project snapshot "
            f"{orb_snapshot_id} (checkpoint {checkpoint_id})"
        )
        on_snapshot_saved(orb_snapshot_id, checkpoint_id, snap_spec)
        return

    durable = client.wait_for_checkpoint(
        checkpoint_id, timeout_seconds=_remaining(deadline, floor=5.0)
    )
    previous = store.set_project_snapshot(
        orb_snapshot_id, durable.id, mode="disk", team_id=effective_team
    )
    if previous and previous != durable.id and previous not in store.referenced_checkpoint_ids():
        _safe_delete_checkpoint(client, previous, deadline)
    log(f"Saved project snapshot {orb_snapshot_id} -> checkpoint {durable.id}")


def _try_live_snapshot_checkpoint(
    *,
    job: DispatchJob,
    config: ProviderConfig,
    client: SandboxClient,
    store: SnapshotStore,
    sandbox_id: str,
    effective_team: str | None,
    deadline: float,
    log: LogFn,
    on_snapshot_saved: SnapshotSavedFn,
    on_deferred_pause: DeferredPauseFn,
) -> bool:
    """Save `ORB_SNAPSHOT_ID` via a live filesystem checkpoint without pausing the VM.

    Amp only passes `ORB_SNAPSHOT_ID` on `pause` mid-setup, immediately followed by `spawn`
    for the same orb. Keeping the VM `RUNNING` eliminates the full pause -> resume cycle
    (~3.5-4s) so the follow-up `spawn` hits the 0-GET optimistic RUNNING fast path; a deferred
    safety timer pauses the VM if no follow-up `spawn` arrives.
    """
    assert job.orb_snapshot_id is not None
    t0 = time.monotonic()
    try:
        ckpt = client.checkpoint(sandbox_id, ttl_seconds=config.snapshot_ttl_seconds)
    except APIError as exc:
        log(
            f"Live snapshot checkpoint failed for {sandbox_id} ({exc}); "
            "falling back to pause"
        )
        return False

    snap_spec = replace(config.default_spec, team_id=effective_team)
    store.set_orb_sandbox(job.orb_id, sandbox_id, status="RUNNING", team_id=effective_team)
    _record_project_snapshot_from_checkpoint(
        orb_snapshot_id=job.orb_snapshot_id,
        checkpoint_id=ckpt.id,
        sandbox=None,
        snap_spec=snap_spec,
        effective_team=effective_team,
        config=config,
        client=client,
        store=store,
        deadline=deadline,
        log=log,
        on_snapshot_saved=on_snapshot_saved,
    )
    on_deferred_pause(job.orb_id, sandbox_id)
    elapsed_ms = int((time.monotonic() - t0) * 1000)
    log(
        f"Live-checkpointed {sandbox_id} ({ckpt.id}) for snapshot {job.orb_snapshot_id} "
        f"in {elapsed_ms}ms; keeping VM running for immediate follow-up spawn"
    )
    return True


def _handle_pause(
    job: DispatchJob,
    config: ProviderConfig,
    client: SandboxClient,
    store: SnapshotStore,
    deadline: float,
    log: LogFn,
    *,
    authoritative_index: bool = False,
    on_snapshot_saved: SnapshotSavedFn | None = None,
    on_live_snapshot: LiveSnapshotFn | None = None,
    on_deferred_pause: DeferredPauseFn | None = None,
) -> None:
    want_snapshot = bool(config.snapshots_enabled and job.orb_snapshot_id)
    cached_id, cached_state = store.get_orb_sandbox_with_state(job.orb_id)
    cached_team = store.get_orb_team(job.orb_id) or config.default_spec.team_id

    # Fast live-snapshot path under DispatchDaemon: skip GET /sandbox/{id} and skip pausing/resuming
    # the VM during Amp's mid-setup `pause(ORB_SNAPSHOT_ID) -> spawn` cycle!
    if (
        cached_id
        and cached_state == "RUNNING"
        and want_snapshot
        and job.orb_snapshot_id
        and on_deferred_pause is not None
        and config.default_spec.gpu_count == 0
    ):
        if on_live_snapshot is not None:
            snap_spec = replace(config.default_spec, team_id=cached_team)
            store.set_orb_sandbox(job.orb_id, cached_id, status="RUNNING", team_id=cached_team)
            on_live_snapshot(
                job.orb_id,
                cached_id,
                job.orb_snapshot_id,
                snap_spec,
                config.snapshot_ttl_seconds,
            )
            on_deferred_pause(job.orb_id, cached_id)
            log(
                f"Queued async live checkpoint for {cached_id} (snapshot {job.orb_snapshot_id}); "
                "keeping VM running for immediate follow-up spawn"
            )
            return
        if on_snapshot_saved is not None and _try_live_snapshot_checkpoint(
            job=job,
            config=config,
            client=client,
            store=store,
            sandbox_id=cached_id,
            effective_team=cached_team,
            deadline=deadline,
            log=log,
            on_snapshot_saved=on_snapshot_saved,
            on_deferred_pause=on_deferred_pause,
        ):
            return

    # Speculative pause fast path: when local state knows the orb is RUNNING and this is a normal
    # pause (no snapshot), fire POST /pause directly without a preceding GET /sandbox/{id}.
    if (
        cached_id
        and cached_state == "RUNNING"
        and not want_snapshot
        and config.default_spec.gpu_count == 0
    ):
        try:
            paused = client.pause(cached_id)
        except APIError as exc:
            if not _is_pause_unsupported_error(exc):
                log(f"Speculative pause for {cached_id} returned {exc}; reconciling status")
            else:
                log(
                    f"VM pause unsupported for sandbox {cached_id} ({exc}); "
                    "reconciling for filesystem checkpoint + delete"
                )
        else:
            pause_ckpt_id = getattr(paused, "checkpoint_id", None)
            if pause_ckpt_id:
                store.set_orb_checkpoint(job.orb_id, pause_ckpt_id)
            _poll_until_paused(client, cached_id, paused.error_message, deadline)
            effective_team = paused.team_id or cached_team
            store.set_orb_sandbox(
                job.orb_id, cached_id, status="PAUSED", team_id=effective_team
            )
            log(f"Paused sandbox {cached_id} for {job.orb_id}")
            return

    sandbox, _ = _resolve_existing_orb_sandbox(
        client,
        store,
        job.orb_id,
        log,
        team_id=config.default_spec.team_id,
        authoritative_index=authoritative_index,
    )
    if sandbox is None:
        log(f"No active sandbox for {job.orb_id}; pause is a no-op")
        return

    if sandbox.status in ("PENDING", "PROVISIONING"):
        sandbox = _poll_until_running(client, sandbox, deadline)

    effective_team = (
        sandbox.team_id or store.get_orb_team(job.orb_id) or config.default_spec.team_id
    )
    if sandbox.status == "PAUSED":
        store.set_orb_sandbox(
            job.orb_id, sandbox.id, status="PAUSED", team_id=effective_team
        )
        if want_snapshot and job.orb_snapshot_id:
            ckpt_id = store.get_orb_checkpoint(job.orb_id)
            if not ckpt_id:
                checkpoints = client.list_checkpoints(sandbox.id)
                ckpt_id = checkpoints[-1].id if checkpoints else None
            if ckpt_id:
                _record_project_snapshot_from_checkpoint(
                    orb_snapshot_id=job.orb_snapshot_id,
                    checkpoint_id=ckpt_id,
                    sandbox=sandbox,
                    config=config,
                    client=client,
                    store=store,
                    deadline=deadline,
                    log=log,
                    on_snapshot_saved=on_snapshot_saved,
                )
        return

    if sandbox.status in TERMINAL_STATUSES:
        store.remove_orb_sandbox(job.orb_id)
        return

    if sandbox.gpu_count > 0:
        _checkpoint_and_delete_for_pause(
            client=client,
            store=store,
            sandbox=sandbox,
            orb_id=job.orb_id,
            orb_snapshot_id=job.orb_snapshot_id if want_snapshot else None,
            team_id=effective_team,
            deadline=deadline,
            log=log,
        )
        return

    try:
        paused = client.pause(sandbox.id)
    except APIError as exc:
        if _is_pause_unsupported_error(exc):
            log(
                f"VM pause unsupported for sandbox {sandbox.id} ({exc}); "
                "falling back to filesystem checkpoint + delete"
            )
            _checkpoint_and_delete_for_pause(
                client=client,
                store=store,
                sandbox=sandbox,
                orb_id=job.orb_id,
                orb_snapshot_id=job.orb_snapshot_id if want_snapshot else None,
                deadline=deadline,
                log=log,
            )
            return
        raise

    pause_ckpt_id = getattr(paused, "checkpoint_id", None)
    if pause_ckpt_id:
        store.set_orb_checkpoint(job.orb_id, pause_ckpt_id)

    _poll_until_paused(client, sandbox.id, paused.error_message, deadline)
    store.set_orb_sandbox(
        job.orb_id, sandbox.id, status="PAUSED", team_id=effective_team
    )
    log(f"Paused sandbox {sandbox.id} for {job.orb_id}")

    if want_snapshot and job.orb_snapshot_id:
        snap_source_ckpt = pause_ckpt_id
        if not snap_source_ckpt:
            checkpoints = client.list_checkpoints(sandbox.id)
            snap_source_ckpt = checkpoints[-1].id if checkpoints else None
        if snap_source_ckpt:
            _record_project_snapshot_from_checkpoint(
                orb_snapshot_id=job.orb_snapshot_id,
                checkpoint_id=snap_source_ckpt,
                sandbox=sandbox,
                config=config,
                client=client,
                store=store,
                deadline=deadline,
                log=log,
                on_snapshot_saved=on_snapshot_saved,
            )


def _is_pause_unsupported_error(exc: APIError) -> bool:
    lowered = str(exc).lower()
    return any(
        marker in lowered
        for marker in ("volume", "gpu", "cannot be paused", "can't be paused", "not supported")
    )


def _checkpoint_and_delete_for_pause(
    *,
    client: SandboxClient,
    store: SnapshotStore,
    sandbox: Sandbox,
    orb_id: str,
    orb_snapshot_id: str | None,
    team_id: str | None,
    deadline: float,
    log: LogFn,
) -> None:
    ckpt = client.checkpoint(sandbox.id, ttl_seconds=None)
    durable = client.wait_for_checkpoint(
        ckpt.id, timeout_seconds=_remaining(deadline, floor=5.0)
    )
    store.set_orb_checkpoint(orb_id, durable.id)
    if orb_snapshot_id:
        store.set_project_snapshot(
            orb_snapshot_id, durable.id, mode="disk", team_id=team_id
        )
    store.remove_orb_sandbox(orb_id)
    _safe_delete_sandbox(client, sandbox.id)
    log(f"Checkpointed ({durable.id}) and terminated non-pausable sandbox {sandbox.id}")


def expire_stale_project_snapshots(
    client: SandboxClient,
    store: SnapshotStore,
    *,
    ttl_seconds: int | None,
    log_fn: LogFn = default_log,
) -> int:
    """Delete project snapshot checkpoints older than `ttl_seconds` across all scopes."""
    if not ttl_seconds or ttl_seconds <= 0:
        return 0
    now = datetime.now(UTC)
    expired = 0
    deadline = time.monotonic() + 60.0
    modes = store.all_project_snapshot_modes(all_scopes=True)

    for raw_key, ckpt_id in list(store.all_project_snapshots(all_scopes=True).items()):
        if modes.get(raw_key) == "uploading":
            continue
        try:
            ckpt = client.get_checkpoint(ckpt_id)
        except APIError:
            store.remove_raw_project_snapshot_key(raw_key)
            expired += 1
            continue

        age = (now - _aware_utc(ckpt.created_at)).total_seconds()
        if ckpt.state != "DURABLE" or ckpt.merge == "failed" or age >= ttl_seconds:
            store.remove_raw_project_snapshot_key(raw_key)
            if ckpt_id not in store.referenced_checkpoint_ids():
                _safe_delete_checkpoint(client, ckpt_id, deadline)
            log_fn(f"Expired project snapshot {raw_key} (checkpoint {ckpt_id}, age={int(age)}s)")
            expired += 1
    return expired


def _handle_delete(
    job: DispatchJob,
    config: ProviderConfig,
    client: SandboxClient,
    store: SnapshotStore,
    deadline: float,
    log: LogFn,
) -> None:
    effective_team = store.get_orb_team(job.orb_id) or config.default_spec.team_id
    active, terminated = list_sandboxes_for_orb(
        client, job.orb_id, team_id=effective_team
    )
    cached_id = store.get_orb_sandbox(job.orb_id)
    known_ids = {s.id for s in active} | {s.id for s in terminated}
    if cached_id and cached_id not in known_ids:
        with contextlib.suppress(APIError):
            sbx = client.get(cached_id)
            if sbx.status in TERMINAL_STATUSES:
                terminated.append(sbx)
            else:
                active.append(sbx)

    all_sandboxes = [*active, *terminated]

    for sbx in active:
        log(f"Deleting sandbox {sbx.id} for {job.orb_id}")
        _safe_delete_sandbox(client, sbx.id)

    store.remove_orb_checkpoint(job.orb_id)
    store.remove_orb_sandbox(job.orb_id)

    protected_checkpoints = store.referenced_checkpoint_ids()
    candidate_checkpoint_ids: set[str] = set()

    for sbx in all_sandboxes:
        try:
            for ckpt in client.list_checkpoints(sbx.id):
                if ckpt.id not in protected_checkpoints:
                    candidate_checkpoint_ids.add(ckpt.id)
        except APIError:
            continue

    for ckpt_id in sorted(candidate_checkpoint_ids):
        _safe_delete_checkpoint(client, ckpt_id, deadline)


def _safe_delete_sandbox(client: SandboxClient, sandbox_id: str) -> None:
    try:
        client.delete(sandbox_id)
    except APIError as exc:
        if "HTTP 404" in str(exc) or "not found" in str(exc).lower():
            return
        raise


def _safe_delete_checkpoint(
    client: SandboxClient, checkpoint_id: str, deadline: float
) -> None:
    delay = 0.25
    for attempt in range(4):
        try:
            client.delete_checkpoint(checkpoint_id)
            return
        except APIError as exc:
            msg = str(exc)
            if "HTTP 404" in msg or "not found" in msg.lower():
                return
            if "HTTP 409" in msg and attempt < 3 and (deadline - time.monotonic()) > delay:
                time.sleep(delay)
                delay *= 2.0
                continue
            default_log(f"Warning: could not delete checkpoint {checkpoint_id}: {exc}")
            return
