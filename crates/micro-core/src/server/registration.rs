use std::{
    collections::BTreeMap,
    net::SocketAddr,
    sync::{Arc, atomic::Ordering},
};

use crate::{
    errors::{Error, Result},
    registry,
};
use parking_lot::RwLock;

use super::{Handler, Options, Server, StreamHandler};

impl Server {
    /// Builds the registry record for this server.
    #[must_use]
    pub fn service_record(&self) -> registry::Service {
        build_service_record(
            &self.options,
            *self.bound.read(),
            &self.handlers,
            &self.stream_handlers,
            &self.subscriber_endpoints,
        )
    }

    /// Registers this server's node.
    ///
    /// # Errors
    /// Propagates registry failures.
    pub async fn register(&self) -> Result<()> {
        let record = self.service_record();
        tracing::info!(
            micro.service = %record.name,
            micro.node = %record.nodes.first().map(|n| n.address.clone()).unwrap_or_default(),
            "registering service"
        );
        let mut last_error = None;
        for attempt in 0..3 {
            match self
                .options
                .registry
                .register(record.clone(), self.register_options())
                .await
            {
                Ok(()) => {
                    self.registered.store(true, Ordering::Relaxed);
                    self.start_renewal();
                    return Ok(());
                }
                Err(err) => {
                    last_error = Some(err);
                    if attempt + 1 < 3 {
                        tokio::time::sleep(crate::util::go_backoff(attempt + 1)).await;
                    }
                }
            }
        }
        Err(last_error.unwrap_or_else(|| {
            Error::service_unavailable("go.micro.server", "registration failed")
        }))
    }

    /// Deregisters this server's node.
    ///
    /// # Errors
    /// Propagates registry failures.
    pub async fn deregister(&self) -> Result<()> {
        if let Some(handle) = self.renewal.lock().take() {
            handle.abort();
        }
        let result = self
            .options
            .registry
            .deregister(self.service_record())
            .await;
        if result.is_ok() {
            self.registered.store(false, Ordering::Relaxed);
        }
        result
    }

    /// Runs the configured pre-registration health check.
    ///
    /// # Errors
    /// Propagates the check's error.
    pub(crate) async fn check_registration(&self) -> Result<()> {
        match &self.options.register_check {
            Some(check) => check().await,
            None => Ok(()),
        }
    }

    fn register_options(&self) -> registry::RegisterOptions {
        registry::RegisterOptions {
            ttl: self.options.register_ttl.as_secs(),
            ..Default::default()
        }
    }

    pub(crate) fn start_renewal(&self) {
        let interval = self.options.register_interval;
        if interval.is_zero() {
            return;
        }
        let token = self.cancel.lock().clone();
        let mut renewal = self.renewal.lock();
        if renewal.is_some() {
            return;
        }
        let options = Arc::clone(&self.options);
        let handlers = Arc::clone(&self.handlers);
        let stream_handlers = Arc::clone(&self.stream_handlers);
        let subscribers = Arc::clone(&self.subscriber_endpoints);
        let bound = Arc::clone(&self.bound);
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
                            if let Some(check) = &options.register_check
                                && let Err(err) = check().await
                            {
                                tracing::warn!(error = %err, "register check failed");
                                if !registered.load(Ordering::Relaxed) {
                                    continue;
                                }
                                let record = build_service_record(
                                    &options,
                                    *bound.read(),
                                    &handlers,
                                    &stream_handlers,
                                    &subscribers,
                                );
                                match options.registry.deregister(record).await {
                                    Ok(()) => registered.store(false, Ordering::Relaxed),
                                    Err(err) => tracing::warn!(error = %err, "deregister after failed register check failed"),
                                }
                                // Go's registrar falls through and registers
                                // again on the same tick after deregistering.
                            }
                            let record = build_service_record(
                                &options,
                                *bound.read(),
                                &handlers,
                                &stream_handlers,
                                &subscribers,
                            );
                            let renew = registry::RegisterOptions {
                                ttl: options.register_ttl.as_secs(),
                                ..Default::default()
                            };
                            match options.registry.register(record, renew).await {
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
}

fn build_service_record(
    options: &Options,
    bound: Option<SocketAddr>,
    handlers: &RwLock<BTreeMap<String, Arc<dyn Handler>>>,
    stream_handlers: &RwLock<BTreeMap<String, Arc<dyn StreamHandler>>>,
    subscribers: &RwLock<BTreeMap<String, registry::Endpoint>>,
) -> registry::Service {
    let address = if options.advertise.is_empty() {
        bound.map(|addr| addr.to_string()).unwrap_or_default()
    } else {
        options.advertise.clone()
    };

    let mut endpoints: Vec<registry::Endpoint> = handlers
        .read()
        .values()
        .map(|handler| handler.registry_endpoint())
        .collect();
    endpoints.extend(
        stream_handlers
            .read()
            .keys()
            .map(|endpoint| registry::Endpoint {
                name: endpoint.clone(),
                metadata: BTreeMap::from([("stream".to_owned(), "true".to_owned())]),
                ..registry::Endpoint::default()
            }),
    );
    endpoints.extend(subscribers.read().values().cloned());
    endpoints.sort_by(|a, b| a.name.cmp(&b.name));

    let mut node_metadata = options.metadata.clone();
    node_metadata.insert("transport".to_owned(), options.transport.string());
    node_metadata.insert("server".to_owned(), "mucp".to_owned());
    // Go always has a broker and records its driver name; the HTTP broker is
    // the default when the composition root did not supply one.
    node_metadata.insert("broker".to_owned(), options.broker.clone());
    node_metadata.insert("registry".to_owned(), options.registry.string());
    node_metadata.insert("protocol".to_owned(), "mucp".to_owned());

    // Go registers nodes as `<service>-<id>`; `Options.id` stays bare.
    let node_id = format!("{}-{}", options.name, options.id);

    registry::Service {
        name: options.name.clone(),
        version: options.version.clone(),
        metadata: BTreeMap::new(),
        endpoints,
        nodes: vec![registry::Node {
            id: node_id,
            address,
            metadata: node_metadata,
        }],
    }
}
