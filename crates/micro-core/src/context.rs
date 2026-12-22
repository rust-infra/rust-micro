//! Per-request context.
//!
//! Rust has no implicit `context.Context`, so the context is an explicit
//! argument on handlers that need it. The `#[micro::handler]` macro also allows
//! omitting it for the common case.
//!
//! [`Context::metadata`] is the string map that travels across the RPC boundary.
//! [`Context::extensions`] holds typed, process-local values and is never
//! serialised into transport headers.
//!
//! | field | value type | crosses the wire |
//! | --- | --- | --- |
//! | `metadata` | `String -> String` | yes, as transport headers |
//! | `extensions` | any `Send + Sync + 'static` type | no, process-local only |

use std::{
    any::{Any, TypeId},
    collections::BTreeMap,
    fmt,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use crate::{auth::Account, metadata::Metadata};

/// Typed, process-local extension storage attached to a [`Context`].
///
/// This uses the same type-map pattern as `http::Extensions`: [`TypeId`] is
/// the runtime key for a concrete type, and `Arc<dyn Any + Send + Sync>`
/// erases the value so one map can hold many unrelated types. The bounds on
/// extension methods are deliberate:
///
/// - `'static` is required by [`Any`] so values can be downcast safely;
/// - `Send + Sync` keeps [`Context`] usable across async tasks.
///
/// Clones of this map hold the same [`Arc`] values, while replacing or
/// removing an entry only changes the map that performed the operation.
/// Unlike [`Metadata`], extensions are never serialised into transport
/// headers.
#[derive(Clone, Default)]
pub struct Extensions {
    // Type-erased storage: `TypeId::of::<T>()` is used as the key when inserting
    // a `T`, and the erased `Arc` is downcast back to `T` on lookup.
    values: BTreeMap<TypeId, Arc<dyn Any + Send + Sync>>,
}

impl fmt::Debug for Extensions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Extensions")
            .field("len", &self.values.len())
            .finish()
    }
}

impl Extensions {
    /// Creates an empty extension map.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Number of stored extension values.
    #[must_use]
    pub fn len(&self) -> usize {
        self.values.len()
    }

    /// Whether no extension values are stored.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.values.is_empty()
    }

    /// Stores a value, replacing any previous value of the same type.
    ///
    /// Clones of this map keep an [`Arc`] to the previous value.
    pub fn insert<T>(&mut self, value: T)
    where
        T: Send + Sync + 'static,
    {
        // Key by runtime type id so distinct types cannot collide.
        self.values.insert(TypeId::of::<T>(), Arc::new(value));
    }

    /// Borrows the stored value of type `T`.
    #[must_use]
    pub fn extension<T>(&self) -> Option<&T>
    where
        T: Send + Sync + 'static,
    {
        // The entry is keyed by `TypeId::of::<T>()`, so a successful lookup
        // was inserted as `T`; the downcast is still checked instead of
        // panicking in library code.
        self.values.get(&TypeId::of::<T>())?.downcast_ref::<T>()
    }

    /// Removes and returns the stored value of type `T`.
    ///
    /// Existing clones keep their shared reference to the value.
    pub fn remove<T>(&mut self) -> Option<Arc<T>>
    where
        T: Send + Sync + 'static,
    {
        // `ok()` turns the defensive downcast mismatch into `None`; a mismatch
        // is not reachable while the map key and stored value are paired here.
        self.values.remove(&TypeId::of::<T>())?.downcast::<T>().ok()
    }
}

/// Per-call context passed to handlers and wrappers.
///
/// The correlation id and metadata travel across RPC frames; extensions,
/// deadline, and account are process-local state. Clones share
/// `response_metadata`, so a handler can set response metadata on its copy
/// while the server reads it after the handler returns, and a client call
/// wrapper can clone the context while still exposing response metadata to
/// the caller.
#[derive(Clone, Debug, Default)]
pub struct Context {
    /// Request correlation id, sent as `Micro-Id`.
    id: String,
    /// String headers copied to and from transport frames.
    metadata: Metadata,
    /// Typed process-local values that never travel over the wire.
    extensions: Extensions,
    response_metadata: Arc<Mutex<Metadata>>,
    /// Absolute deadline used by [`Context::remaining`] and [`Context::is_expired`].
    deadline: Option<Instant>,
    /// Verified identity attached by an auth wrapper after checking
    /// `Authorization` or `Micro-Auth`; handlers read it via [`Context::account`].
    account: Option<Account>,
}

impl Context {
    /// Creates a context with the given request id.
    #[must_use]
    pub fn new(id: impl Into<String>) -> Self {
        Self {
            id: id.into(),
            ..Self::default()
        }
    }

    /// Request correlation id (`Micro-Id`).
    #[must_use]
    pub fn id(&self) -> &str {
        &self.id
    }

    /// Incoming/outgoing metadata.
    ///
    /// These string entries are copied to and from transport headers. Values
    /// that must stay local should use [`Context::extensions`] instead.
    #[must_use]
    pub fn metadata(&self) -> &Metadata {
        &self.metadata
    }

    /// Mutable metadata, e.g. to attach a trace id before a call.
    pub fn metadata_mut(&mut self) -> &mut Metadata {
        &mut self.metadata
    }

    /// Replaces the metadata map.
    #[must_use]
    pub fn with_metadata(mut self, metadata: Metadata) -> Self {
        self.metadata = metadata;
        self
    }

    /// Reads a single metadata value.
    #[must_use]
    pub fn value(&self, key: &str) -> Option<&str> {
        self.metadata.get(key)
    }

    /// Sets a metadata value.
    pub fn set_value(&mut self, key: impl AsRef<str>, value: impl Into<String>) {
        self.metadata.set(key, value);
    }

    /// Typed, process-local extension values.
    ///
    /// Values stored here are never copied into transport headers; use
    /// [`Context::metadata`] for data that must cross the RPC boundary.
    #[must_use]
    pub fn extensions(&self) -> &Extensions {
        &self.extensions
    }

    /// Mutable typed, process-local extension values.
    pub fn extensions_mut(&mut self) -> &mut Extensions {
        &mut self.extensions
    }

    /// Attaches one typed, process-local extension value.
    #[must_use]
    pub fn with_extension<T>(mut self, value: T) -> Self
    where
        T: Send + Sync + 'static,
    {
        self.extensions.insert(value);
        self
    }

    /// Sets a deadline relative to now.
    pub fn set_deadline(&mut self, timeout: Duration) {
        self.deadline = Instant::now().checked_add(timeout);
    }

    /// Remaining time before the deadline, or `None` if unbounded.
    #[must_use]
    pub fn remaining(&self) -> Option<Duration> {
        self.deadline
            .map(|at| at.saturating_duration_since(Instant::now()))
    }

    /// Whether the deadline has passed.
    #[must_use]
    pub fn is_expired(&self) -> bool {
        self.deadline.is_some_and(|at| Instant::now() >= at)
    }

    /// Authenticated account, when the `auth` wrapper populated one.
    #[must_use]
    pub fn account(&self) -> Option<&Account> {
        self.account.as_ref()
    }

    /// Attaches an authenticated account.
    #[must_use]
    pub fn with_account(mut self, account: Account) -> Self {
        self.account = Some(account);
        self
    }

    /// Response metadata: what a server handler returns to its caller, or what
    /// a client received from the callee.
    #[must_use]
    pub fn response_metadata(&self) -> Metadata {
        self.response_metadata
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    /// Reads one response metadata value.
    #[must_use]
    pub fn response_value(&self, key: &str) -> Option<String> {
        self.response_metadata
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(key)
            .map(str::to_owned)
    }

    /// Sets one response metadata value, for example `x-request-id`.
    pub fn set_response_value(&self, key: impl AsRef<str>, value: impl Into<String>) {
        self.response_metadata
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .set(key, value);
    }

    /// Replaces the response metadata map.
    pub fn set_response_metadata(&self, metadata: Metadata) {
        *self
            .response_metadata
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = metadata;
    }

    /// Clears response metadata, for example before a new client call.
    pub fn clear_response_metadata(&self) {
        *self
            .response_metadata
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Metadata::new();
    }

    pub(crate) fn response_metadata_handle(&self) -> Arc<Mutex<Metadata>> {
        Arc::clone(&self.response_metadata)
    }
}

/// Builds a context from HTTP headers, using `Micro-Id` or generating one.
pub(crate) fn from_headers(headers: &http::HeaderMap) -> Context {
    let id = headers
        .get("Micro-Id")
        .and_then(|value| value.to_str().ok())
        .filter(|value| !value.is_empty())
        .map_or_else(|| crate::util::unique_id(""), ToOwned::to_owned);
    let mut ctx = Context::new(id);
    for (name, value) in headers {
        if let Ok(value) = value.to_str() {
            ctx.set_value(name.as_str(), value);
        }
    }
    ctx
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn huge_deadline_is_ignored_instead_of_panicking() {
        let mut context = Context::new("1");
        context.set_deadline(Duration::MAX);
        assert!(context.remaining().is_none());
    }

    #[test]
    fn builds_context_from_http_headers() {
        let mut headers = http::HeaderMap::new();
        headers.insert("Micro-Id", http::HeaderValue::from_static("req-1"));
        headers.insert("X-Trace-Id", http::HeaderValue::from_static("trace-1"));

        let context = from_headers(&headers);
        assert_eq!(context.id(), "req-1");
        assert_eq!(context.value("Micro-Id"), Some("req-1"));
        assert_eq!(context.value("X-Trace-Id"), Some("trace-1"));
    }

    #[test]
    fn missing_micro_id_generates_a_request_id() {
        let mut headers = http::HeaderMap::new();
        headers.insert("X-Test", http::HeaderValue::from_static("yes"));

        let context = from_headers(&headers);
        assert!(!context.id().is_empty());
        assert_eq!(context.value("X-Test"), Some("yes"));
        assert_eq!(context.value("Micro-Id"), None);
    }

    #[test]
    fn extensions_store_typed_process_local_values() {
        struct RequestMarker(usize);

        let mut context = Context::new("1");
        assert!(context.extensions().is_empty());

        context.extensions_mut().insert(RequestMarker(7));
        context.extensions_mut().insert(41u32);
        assert_eq!(context.extensions().len(), 2);
        assert_eq!(
            context
                .extensions()
                .extension::<RequestMarker>()
                .map(|m| m.0),
            Some(7)
        );
        assert_eq!(context.extensions().extension::<u32>(), Some(&41));
        assert!(context.metadata().is_empty());

        let cloned = context.clone();
        context.extensions_mut().insert(42u32);
        assert_eq!(context.extensions().extension::<u32>(), Some(&42));
        assert_eq!(cloned.extensions().extension::<u32>(), Some(&41));

        let removed = context.extensions_mut().remove::<u32>();
        assert_eq!(removed.as_deref(), Some(&42));
        assert!(context.extensions().extension::<u32>().is_none());
        assert_eq!(cloned.extensions().extension::<u32>(), Some(&41));
    }

    #[test]
    fn with_extension_is_chainable() {
        let context = Context::new("1").with_extension(5u8).with_extension("tag");
        assert_eq!(context.extensions().extension::<u8>(), Some(&5));
        assert_eq!(context.extensions().extension::<&str>(), Some(&"tag"));
    }

    #[test]
    fn response_metadata_is_shared_across_clones() {
        let context = Context::new("1");
        context.set_response_value("x-request-id", "req-1");

        let cloned = context.clone();
        assert_eq!(
            cloned.response_value("x-request-id").as_deref(),
            Some("req-1")
        );

        cloned.set_response_value("x-request-id", "req-2");
        assert_eq!(
            context.response_value("x-request-id").as_deref(),
            Some("req-2")
        );

        context.clear_response_metadata();
        assert!(cloned.response_metadata().is_empty());
    }
}
