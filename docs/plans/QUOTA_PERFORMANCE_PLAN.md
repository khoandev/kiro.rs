# Quota-aware performance optimization plan

## Goal

Cut avoidable CPU and RAM churn on scheduling, balance refresh, quota alerts, and cache persistence paths, especially when many credentials are `QuotaExceeded` or otherwise disabled.

Keep all existing semantics:
- disabled credentials never return to scheduling unless their original recovery path allows it;
- quota reset recovery still probes only after `nextResetAt`;
- admin API response shapes do not change;
- `Retry-After` behavior for throttled/RPM-limited enabled credentials is preserved.

## Findings (current code)

1. `AdminService::refresh_all_balances` (`src/admin/service.rs:1752`) calls `MultiTokenManager::snapshot()` once per round. `snapshot()` (`src/kiro/token_manager.rs:3960`) clones every credential field and recomputes SHA-256 hashes of every refresh token/API key. For disabled quota entries, the refresh loop only needs id, disabled state, quota episode, and a small cache summary.
2. The same refresh loop clones the entire `balance_cache` into `cache_snapshot` (`src/admin/service.rs:1757`), doubles memory each round, and calls `current_quota_exceeded_episode()` on errors (`src/admin/service.rs:1951`), which takes another full `snapshot()`.
3. `AdminService::current_quota_exceeded_episode` (`src/admin/service.rs:1551`) uses full `snapshot()` just to read one entry. It runs twice per uncached `get_balance` and during auto-disable/error paths.
4. `QuotaAlerts::overview` (`src/admin/quota_alerts/mod.rs:248`) calls full `snapshot()` to read only id, email, disabled reason, and `quotaExceededAt`. It runs on alert API reads and repeatedly in `process_round`.
5. `QuotaAlerts::process_round` (`src/admin/quota_alerts/mod.rs:387`) builds an overview even when both account and pool alert modes are disabled. That is pure background work with no possible recipient.
6. Disabled credentials keep their `model_cache` response and `model_refresh_locks` entry. Model cache entries hold full model lists; with many exhausted accounts this is retained RAM. `remove_model_cache` exists (`src/kiro/token_manager.rs:1975`) but disable paths do not call it. Runtime disable paths are at `src/kiro/token_manager.rs:3371,3447,3516,3703,3790,3856,4218` plus `set_disabled`.
7. `has_available_credentials` (`src/kiro/token_manager.rs:2404`) scans all entries, then calls `try_self_heal` (`src/kiro/token_manager.rs:3584`) which scans all entries again. With every credential quota-disabled, every request pays two full scans. `acquire_context_impl` (`src/kiro/token_manager.rs:2656`) repeats similar scans on its failure path.
8. `save_balance_cache` (`src/admin/service.rs:3888`) serializes and writes the full map while holding the `balance_cache` mutex, including a synchronous PostgreSQL round-trip. Batch UI balance refreshes can trigger one full write per credential and block all balance readers during I/O.

## Changes

### 1. Lightweight quota snapshots and targeted episode lookup

In `src/kiro/token_manager.rs`:
- Add `QuotaRefreshEntry { id: u64, episode: Option<String> }`; `episode` is `Some(...)` only for disabled `QuotaExceeded` entries, using `quota_exceeded_at` RFC3339 or `"legacy"`.
- Add `QuotaOverviewEntry { id: u64, episode: Option<String>, email: Option<String> }`.
- Add `quota_refresh_snapshot()` and `quota_overview_snapshot()`:
  - include enabled credentials and disabled `QuotaExceeded` credentials;
  - omit disabled credentials with other reasons;
  - do not clone credentials, metadata, groups, proxies, or compute token hashes.
- Add `quota_exceeded_episode_for(id: u64) -> Option<String>` for single-entry lookup without cloning the manager snapshot.

Replace consumers:
- `AdminService::current_quota_exceeded_episode` delegates to `quota_exceeded_episode_for`.
- `AdminService::refresh_all_balances` uses `quota_refresh_snapshot()`.
- `QuotaAlerts::overview` uses `quota_overview_snapshot()`.
- Keep `snapshot()` unchanged for admin credential listings/export and tests that need full fields.

### 2. Remove full balance-cache cloning and per-entry snapshots from refresh

In `src/admin/service.rs`:
- Stop cloning `balance_cache` into `cache_snapshot`.
- Compute `fallback_reset_at` under a short cache lock.
- For each disabled quota entry, read only that entry from `balance_cache` under a short lock, compute reset/retirement flags, and clone `cached.data` only when the frozen confirmed sample is actually reused.
- Refactor reset helpers (`quota_exceeded_relevant_reset_at`, `quota_recovery_reset_at`) to operate on the one cached entry plus fallback instead of a full `HashMap`.
- Replace the error-path `current_quota_exceeded_episode` call with `quota_exceeded_episode_for`.
- Ensure no cache lock is held across `fetch_balance(...).await`.

### 3. Drop per-credential caches when credentials are disabled

In `src/kiro/token_manager.rs`:
- Collect newly disabled ids on each runtime disable path and call `remove_model_cache(id)` after releasing the `entries` lock:
  - `report_failure_for_request` (when threshold reached),
  - `report_suspended_for_request`,
  - `batch_mark_suspended`,
  - `report_quota_exhausted_for_request`,
  - `report_refresh_failure`,
  - `report_refresh_token_invalid`,
  - `disable_quota_exceeded`,
  - `set_disabled(..., true)`,
  - `mark_quota_exceeded_refresh_token_invalid`.
- Keep generation invalidation so an in-flight model refresh cannot repopulate the cache after disable.
- Make `warm_model_cache_for` runtime-safe (`Handle::try_current()`) and call it best-effort after a successful quota recovery in `refresh_all_balances`, so recovered credentials regain model filtering without blocking recovery.
- On disable, clear transient per-credential allocation state (`rpm_window`, throttle fields) that cannot apply while disabled.

### 4. Skip alert and selection work that cannot produce a result

In `src/admin/quota_alerts/mod.rs`:
- Return early from `process_round` when neither `settings.account.enabled` nor `settings.pool.enabled` is true; do not build `PoolOverview`.

In `src/kiro/token_manager.rs`:
- Rework `has_available_credentials` to classify entries in one pass:
  - available candidate;
  - `TooManyFailures` self-heal candidate (matching group/model);
  - enabled entries in the requested group.
- Call `try_self_heal` only when that same scan found a self-heal candidate.
- In the selection/acquire path, carry the same classification out of the selection scan. If there is no pick, no self-heal candidate, and no enabled credential in the group, return `NoAvailableCredentials` immediately without running RPM/throttle/available-count rescans.
- Preserve the existing slow path when enabled credentials exist but are throttled or RPM-limited, including `Retry-After`.
- In balanced selection, compute `cached_model_support` once per candidate entry instead of twice.

### 5. Coalesce balance-cache persistence

In `src/admin/service.rs`:
- Add a dirty flag and a dedicated persistence mutex for `balance_cache`.
- `save_balance_cache`:
  - marks dirty;
  - takes a usable snapshot of the cache under a short `balance_cache` lock and releases that lock before serialization/storage;
  - coalesces concurrent callers so a burst of balance updates produces at most one additional full write;
  - never holds the `balance_cache` lock during file or PostgreSQL I/O.
- Keep the first save synchronous. Balance cache remains a 5-minute TTL cache, so coalescing cannot change API semantics.

## Verification

Run after the final edit:
- `cargo check --all-targets`
- Focused tests for each touched area:
  - quota snapshot equivalence and legacy episode behavior;
  - `quota_exceeded_episode_for` for enabled, quota-disabled, legacy-disabled, and non-quota-disabled entries;
  - existing `refresh_all_balances_reuses_frozen_quota_exceeded_snapshot_until_reset`;
  - quota alert round processing with alerts disabled and with enabled/quota/retired accounts;
  - model cache removal after disable and re-warm after quota recovery;
  - all-quota-disabled `has_available_credentials`/`acquire_context` fast failure;
  - throttled/RPM-limited retained behavior;
  - coalesced balance-cache persistence and unchanged cache contents.

Add only targeted regression tests for these edge cases. No new benchmark framework or dependency.

## Out of scope / explicitly not changing

- Full admin credential snapshot format and UI pagination.
- Credential storage format or PostgreSQL schema.
- Upstream retry/backoff policy.
- Trace/usage log retention.
