use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};

use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::cache::now_iso;
use crate::contracts::{HostHealth, HostStatus, RemoteConfig};
use crate::remote_url::{resolve_host, ResolvedHost};

#[derive(Debug, Clone)]
struct HostState {
    resolved: ResolvedHost,
    semaphore: Arc<Semaphore>,
    consecutive_failures: u32,
    tripped_reason: Option<String>,
    status: HostStatus,
    last_message: Option<String>,
    checked_at: Option<String>,
}

/// Coordinates per-host concurrency semaphores and circuit breaking so a slow or unreachable
/// forge (e.g., corporate GitLab off VPN) short-circuits quickly without blocking other hosts.
#[derive(Clone)]
pub struct HostScheduler {
    config: RemoteConfig,
    hosts: Arc<Mutex<HashMap<String, HostState>>>,
}

impl HostScheduler {
    pub fn new(config: RemoteConfig) -> Self {
        Self {
            config,
            hosts: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub fn resolved_host(&self, host: &str) -> ResolvedHost {
        resolve_host(host, &self.config)
    }

    fn ensure_host(&self, host: &str) -> (Arc<Semaphore>, ResolvedHost, Option<String>) {
        let key = host.to_ascii_lowercase();
        let mut guard = self.hosts.lock().expect("host scheduler mutex poisoned");
        let entry = guard.entry(key).or_insert_with(|| {
            let resolved = resolve_host(host, &self.config);
            let semaphore = Arc::new(Semaphore::new(resolved.max_concurrency));
            HostState {
                resolved,
                semaphore,
                consecutive_failures: 0,
                tripped_reason: None,
                status: HostStatus::Ok,
                last_message: None,
                checked_at: None,
            }
        });
        (
            Arc::clone(&entry.semaphore),
            entry.resolved.clone(),
            entry.tripped_reason.clone(),
        )
    }

    /// Returns `Ok((permit, resolved_host))` when the host is healthy, or `Err(reason)` when the
    /// host circuit breaker has already tripped.
    pub async fn acquire(
        &self,
        host: &str,
    ) -> Result<(OwnedSemaphorePermit, ResolvedHost), String> {
        let (semaphore, resolved, tripped) = self.ensure_host(host);
        if let Some(reason) = tripped {
            return Err(reason);
        }
        let permit = semaphore
            .acquire_owned()
            .await
            .map_err(|_| "Host scheduler closed".to_string())?;

        // Re-check circuit breaker after waiting for a slot so queued tasks bail out immediately
        // if an earlier in-flight task tripped the host.
        if let Some(reason) = self.tripped_reason(host) {
            return Err(reason);
        }
        Ok((permit, resolved))
    }

    pub fn tripped_reason(&self, host: &str) -> Option<String> {
        let key = host.to_ascii_lowercase();
        let guard = self.hosts.lock().expect("host scheduler mutex poisoned");
        guard.get(&key).and_then(|s| s.tripped_reason.clone())
    }

    pub fn record_success(&self, host: &str) {
        let key = host.to_ascii_lowercase();
        let mut guard = self.hosts.lock().expect("host scheduler mutex poisoned");
        let state = guard.entry(key).or_insert_with(|| {
            let resolved = resolve_host(host, &self.config);
            HostState {
                semaphore: Arc::new(Semaphore::new(resolved.max_concurrency)),
                resolved,
                consecutive_failures: 0,
                tripped_reason: None,
                status: HostStatus::Ok,
                last_message: None,
                checked_at: None,
            }
        });
        state.consecutive_failures = 0;
        state.status = HostStatus::Ok;
        state.last_message = None;
        state.checked_at = Some(now_iso());
    }

    /// Records a host-level connectivity/timeout failure. Trips the circuit breaker once the
    /// configured consecutive failure threshold is reached.
    pub fn record_connectivity_failure(&self, host: &str, reason: &str) {
        let key = host.to_ascii_lowercase();
        let threshold = self.config.circuit_breaker_threshold.max(1);
        let mut guard = self.hosts.lock().expect("host scheduler mutex poisoned");
        let state = guard.entry(key).or_insert_with(|| {
            let resolved = resolve_host(host, &self.config);
            HostState {
                semaphore: Arc::new(Semaphore::new(resolved.max_concurrency)),
                resolved,
                consecutive_failures: 0,
                tripped_reason: None,
                status: HostStatus::Ok,
                last_message: None,
                checked_at: None,
            }
        });
        state.consecutive_failures = state.consecutive_failures.saturating_add(1);
        state.checked_at = Some(now_iso());
        state.last_message = Some(reason.to_string());
        if state.consecutive_failures >= threshold {
            state.status = HostStatus::Unreachable;
            state.tripped_reason = Some(format!(
                "Host circuit breaker open after {} consecutive failures: {}",
                state.consecutive_failures, reason
            ));
        } else {
            state.status = HostStatus::Degraded;
        }
    }

    /// Immediately trips the host for authentication errors so remaining repos do not spam 401s.
    pub fn record_auth_failure(&self, host: &str, reason: &str) {
        let key = host.to_ascii_lowercase();
        let mut guard = self.hosts.lock().expect("host scheduler mutex poisoned");
        let state = guard.entry(key).or_insert_with(|| {
            let resolved = resolve_host(host, &self.config);
            HostState {
                semaphore: Arc::new(Semaphore::new(resolved.max_concurrency)),
                resolved,
                consecutive_failures: 0,
                tripped_reason: None,
                status: HostStatus::AuthMissing,
                last_message: None,
                checked_at: None,
            }
        });
        state.consecutive_failures = state.consecutive_failures.saturating_add(1);
        state.checked_at = Some(now_iso());
        state.status = HostStatus::AuthMissing;
        state.last_message = Some(reason.to_string());
        state.tripped_reason = Some(reason.to_string());
    }

    /// Records a single-repository failure (e.g. 404 or deleted remote) without tripping the host.
    pub fn record_repo_error(&self, host: &str) {
        let key = host.to_ascii_lowercase();
        let mut guard = self.hosts.lock().expect("host scheduler mutex poisoned");
        if let Some(state) = guard.get_mut(&key) {
            state.checked_at = Some(now_iso());
        }
    }

    pub fn host_health_snapshot(&self) -> BTreeMap<String, HostHealth> {
        let guard = self.hosts.lock().expect("host scheduler mutex poisoned");
        let mut out = BTreeMap::new();
        for (host, state) in guard.iter() {
            out.insert(
                host.clone(),
                HostHealth {
                    provider: state.resolved.provider,
                    api_url: state.resolved.api_url.clone(),
                    status: state.status,
                    checked_at: state.checked_at.clone().unwrap_or_else(now_iso),
                    consecutive_failures: state.consecutive_failures,
                    message: state.last_message.clone(),
                },
            );
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn circuit_breaker_trips_after_threshold_and_isolates_other_hosts() {
        let cfg = RemoteConfig {
            circuit_breaker_threshold: 2,
            ..RemoteConfig::default()
        };
        let scheduler = HostScheduler::new(cfg);

        scheduler.record_connectivity_failure("gitlab.intra.local", "DNS lookup failed");
        assert!(scheduler.tripped_reason("gitlab.intra.local").is_none());

        scheduler.record_connectivity_failure("gitlab.intra.local", "DNS lookup failed");
        assert!(scheduler.tripped_reason("gitlab.intra.local").is_some());

        // Attempting to acquire on the tripped host returns Err immediately.
        assert!(scheduler.acquire("gitlab.intra.local").await.is_err());

        // Another host remains completely unaffected.
        let (_permit, resolved) = scheduler.acquire("gitlab.com").await.unwrap();
        assert_eq!(resolved.host, "gitlab.com");
    }
}
