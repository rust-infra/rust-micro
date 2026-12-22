use std::{collections::BTreeMap, sync::Arc};

use parking_lot::RwLock;

use crate::{
    errors::Result,
    registry::{self, registrar::Registrar},
};

use super::{Handler, Options, Server, StreamHandler};

impl Server {
    /// Builds the registry record for this server.
    #[must_use]
    pub fn service_record(&self) -> registry::Service {
        build_service_record(
            &self.options,
            self.bound.read().clone(),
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
        self.registrar.register_with_retries(3).await
    }

    /// Deregisters this server's node.
    ///
    /// # Errors
    /// Propagates registry failures.
    pub async fn deregister(&self) -> Result<()> {
        self.registrar.deregister().await
    }

    /// Runs the configured pre-registration health check.
    ///
    /// # Errors
    /// Propagates the check's error.
    pub(crate) async fn check_registration(&self) -> Result<()> {
        self.registrar.check().await
    }

    pub(crate) fn start_renewal(&self) {
        self.registrar.start_renewal();
    }
}

pub(super) fn registrar(
    options: &Arc<Options>,
    bound: &Arc<RwLock<Option<String>>>,
    handlers: &Arc<RwLock<BTreeMap<String, Arc<dyn Handler>>>>,
    stream_handlers: &Arc<RwLock<BTreeMap<String, Arc<dyn StreamHandler>>>>,
    subscribers: &Arc<RwLock<BTreeMap<String, registry::Endpoint>>>,
) -> Registrar {
    let registry = Arc::clone(&options.registry);
    let ttl = options.register_ttl;
    let interval = options.register_interval;
    let check = options.register_check.clone();
    let options = Arc::clone(options);
    let bound = Arc::clone(bound);
    let handlers = Arc::clone(handlers);
    let stream_handlers = Arc::clone(stream_handlers);
    let subscribers = Arc::clone(subscribers);
    Registrar::new(
        registry,
        Arc::new(move || {
            build_service_record(
                &options,
                bound.read().clone(),
                &handlers,
                &stream_handlers,
                &subscribers,
            )
        }),
        ttl,
        interval,
        check,
    )
}

fn build_service_record(
    options: &Options,
    bound: Option<String>,
    handlers: &RwLock<BTreeMap<String, Arc<dyn Handler>>>,
    stream_handlers: &RwLock<BTreeMap<String, Arc<dyn StreamHandler>>>,
    subscribers: &RwLock<BTreeMap<String, registry::Endpoint>>,
) -> registry::Service {
    let address = if options.advertise.is_empty() {
        bound.unwrap_or_default()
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
