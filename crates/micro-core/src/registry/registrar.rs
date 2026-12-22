//! Shared registration and renewal lifecycle for registry-backed services.

use std::{
    future::Future,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use parking_lot::Mutex;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::{
    errors::{Error, Result},
    registry::{RegisterOptions, Registry, Service},
};

/// Health check run before each re-registration, matching Go's `RegisterCheck`.
pub type RegisterCheck =
    Arc<dyn Fn() -> Pin<Box<dyn Future<Output = Result<()>> + Send>> + Send + Sync>;

/// Supplies the current registry record for each registration attempt.
pub(crate) type RecordProvider = Arc<dyn Fn() -> Service + Send + Sync>;

/// Owns registration, renewal, health checks, and deregistration for one node.
pub(crate) struct Registrar {
    registry: Arc<dyn Registry>,
    record: RecordProvider,
    ttl: Duration,
    interval: Duration,
    check: Option<RegisterCheck>,
    registered: Arc<AtomicBool>,
    renewal: Mutex<Option<JoinHandle<()>>>,
    cancel: Mutex<CancellationToken>,
}

impl Registrar {
    pub(crate) fn new(
        registry: Arc<dyn Registry>,
        record: RecordProvider,
        ttl: Duration,
        interval: Duration,
        check: Option<RegisterCheck>,
    ) -> Self {
        Self {
            registry,
            record,
            ttl,
            interval,
            check,
            registered: Arc::new(AtomicBool::new(false)),
            renewal: Mutex::new(None),
            cancel: Mutex::new(CancellationToken::new()),
        }
    }

    /// Registers once and starts the renewal loop on success.
    pub(crate) async fn register(&self) -> Result<()> {
        let record = (self.record)();
        self.register_record(record).await?;
        self.start_renewal();
        Ok(())
    }

    /// Registers with Go's retry/backoff policy and starts renewal on success.
    pub(crate) async fn register_with_retries(&self, attempts: usize) -> Result<()> {
        let record = (self.record)();
        let attempts = attempts.max(1);
        let mut last_error = None;
        for attempt in 0..attempts {
            match self.register_record(record.clone()).await {
                Ok(()) => {
                    self.start_renewal();
                    return Ok(());
                }
                Err(err) => {
                    last_error = Some(err);
                    if attempt + 1 < attempts {
                        tokio::time::sleep(crate::util::go_backoff(attempt + 1)).await;
                    }
                }
            }
        }
        Err(last_error.unwrap_or_else(|| {
            Error::service_unavailable("go.micro.registry", "registration failed")
        }))
    }

    async fn register_record(&self, record: Service) -> Result<()> {
        self.registry
            .register(
                record,
                RegisterOptions {
                    ttl: self.ttl.as_secs(),
                    ..Default::default()
                },
            )
            .await?;
        self.registered.store(true, Ordering::Relaxed);
        Ok(())
    }

    /// Stops renewal and deregisters the current record.
    pub(crate) async fn deregister(&self) -> Result<()> {
        self.abort_renewal();
        let result = self.registry.deregister((self.record)()).await;
        if result.is_ok() {
            self.registered.store(false, Ordering::Relaxed);
        }
        result
    }

    /// Runs the configured pre-registration health check.
    pub(crate) async fn check(&self) -> Result<()> {
        match &self.check {
            Some(check) => check().await,
            None => Ok(()),
        }
    }

    /// Starts the renewal loop if an interval is configured and it is not
    /// already running.
    pub(crate) fn start_renewal(&self) {
        if self.interval.is_zero() {
            return;
        }
        let mut renewal = self.renewal.lock();
        if renewal.is_some() {
            return;
        }
        let token = CancellationToken::new();
        *self.cancel.lock() = token.clone();
        let registry = Arc::clone(&self.registry);
        let record = Arc::clone(&self.record);
        let ttl = self.ttl;
        let interval = self.interval;
        let check = self.check.clone();
        let registered = Arc::clone(&self.registered);
        *renewal = Some(tokio::spawn(tracing::Instrument::instrument(
            async move {
                let mut ticker = tokio::time::interval(interval);
                ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                ticker.tick().await;
                loop {
                    tokio::select! {
                        _ = token.cancelled() => break,
                        _ = ticker.tick() => {
                            if let Some(check) = &check
                                && let Err(err) = check().await
                            {
                                tracing::warn!(error = %err, "register check failed");
                                if !registered.load(Ordering::Relaxed) {
                                    continue;
                                }
                                let service = record();
                                match registry.deregister(service).await {
                                    Ok(()) => registered.store(false, Ordering::Relaxed),
                                    Err(err) => tracing::warn!(error = %err, "deregister after failed register check failed"),
                                }
                                // Go's registrar falls through and registers
                                // again on the same tick after deregistering.
                            }
                            let service = record();
                            let renew = RegisterOptions {
                                ttl: ttl.as_secs(),
                                ..Default::default()
                            };
                            match registry.register(service, renew).await {
                                Ok(()) => registered.store(true, Ordering::Relaxed),
                                Err(err) => tracing::warn!(error = %err, "registry renewal failed"),
                            }
                        }
                    }
                }
            },
            tracing::Span::current(),
        )));
    }

    /// Cancels and awaits the renewal task without deregistering.
    pub(crate) async fn stop(&self) {
        self.cancel.lock().cancel();
        let handle = self.renewal.lock().take();
        if let Some(handle) = handle {
            handle.abort();
            let _ = handle.await;
        }
    }

    fn abort_renewal(&self) {
        if let Some(handle) = self.renewal.lock().take() {
            handle.abort();
        }
    }

    /// Whether the node is currently registered.
    pub(crate) fn is_registered(&self) -> bool {
        self.registered.load(Ordering::Relaxed)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;

    use super::*;
    use crate::registry::{EventType, Registry, WatchOptions, memory::MemoryRegistry};

    fn record(name: &str, address: &str) -> Service {
        Service {
            name: name.to_owned(),
            version: "latest".to_owned(),
            nodes: vec![crate::registry::Node {
                id: format!("{name}-1"),
                address: address.to_owned(),
                ..crate::registry::Node::default()
            }],
            ..Service::default()
        }
    }

    #[tokio::test]
    async fn register_and_deregister_manage_state_and_renewal() {
        let registry = Arc::new(MemoryRegistry::new());
        let calls = Arc::new(AtomicUsize::new(0));
        let calls_for_provider = Arc::clone(&calls);
        let registrar = Registrar::new(
            Arc::clone(&registry) as Arc<dyn Registry>,
            Arc::new(move || {
                let call = calls_for_provider.fetch_add(1, Ordering::SeqCst);
                record("greeter", &format!("127.0.0.1:{}", 1000 + call))
            }),
            Duration::from_secs(1),
            Duration::from_millis(20),
            None,
        );

        registrar.register().await.expect("register");
        assert!(registrar.is_registered());
        assert!(registry.get_service("greeter").await.is_ok());

        tokio::time::timeout(Duration::from_secs(2), async {
            while calls.load(Ordering::SeqCst) < 2 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("renewal should rebuild the record");

        registrar.deregister().await.expect("deregister");
        assert!(!registrar.is_registered());
        assert!(registry.get_service("greeter").await.is_err());
        let after_deregister = calls.load(Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(60)).await;
        assert_eq!(
            calls.load(Ordering::SeqCst),
            after_deregister,
            "deregister must stop renewal"
        );
    }

    #[tokio::test]
    async fn failed_register_check_deregisters_on_renewal() {
        let registry = Arc::new(MemoryRegistry::new());
        let check: RegisterCheck =
            Arc::new(|| Box::pin(async { Err(Error::service_unavailable("test", "unhealthy")) }));
        let registrar = Registrar::new(
            Arc::clone(&registry) as Arc<dyn Registry>,
            Arc::new(|| record("greeter", "127.0.0.1:1000")),
            Duration::from_secs(1),
            Duration::from_millis(20),
            Some(check),
        );
        let mut watcher = registry
            .watch(WatchOptions::default())
            .await
            .expect("watch");

        registrar.register().await.expect("register");
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if let Some(event) = watcher.next().await.expect("watch event")
                    && event.kind == EventType::Delete
                {
                    break;
                }
            }
        })
        .await
        .expect("unhealthy check should deregister");
        registrar.stop().await;
    }

    #[tokio::test]
    async fn stop_cancels_renewal_without_deregistering() {
        let registry = Arc::new(MemoryRegistry::new());
        let calls = Arc::new(AtomicUsize::new(0));
        let calls_for_provider = Arc::clone(&calls);
        let registrar = Registrar::new(
            Arc::clone(&registry) as Arc<dyn Registry>,
            Arc::new(move || {
                calls_for_provider.fetch_add(1, Ordering::SeqCst);
                record("greeter", "127.0.0.1:1000")
            }),
            Duration::from_secs(1),
            Duration::from_millis(20),
            None,
        );

        registrar.register().await.expect("register");
        tokio::time::sleep(Duration::from_millis(50)).await;
        registrar.stop().await;
        let after_stop = calls.load(Ordering::SeqCst);
        assert!(registrar.is_registered());
        tokio::time::sleep(Duration::from_millis(60)).await;
        assert_eq!(calls.load(Ordering::SeqCst), after_stop);
    }
}
