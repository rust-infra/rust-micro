use std::time::{Duration, Instant};

use crate::errors::{Error, Result};

use super::{CallSettings, Client, Options};

/// One idle connection, with the time it was returned to the pool.
struct IdleSocket {
    socket: Box<dyn crate::transport::Socket>,
    created: Instant,
}

/// Idle connection pool, matching Go's `internal/util/pool`.
pub(super) struct ConnectionPool {
    size: usize,
    ttl: Duration,
    close_timeout: Duration,
    idle: std::collections::HashMap<String, Vec<IdleSocket>>,
}

impl ConnectionPool {
    pub(super) fn new(options: &Options) -> Self {
        Self {
            size: options.pool_size,
            ttl: options.pool_ttl,
            close_timeout: options.pool_close_timeout,
            idle: std::collections::HashMap::new(),
        }
    }

    #[cfg(test)]
    pub(super) fn idle_len(&self) -> usize {
        self.idle.values().map(Vec::len).sum()
    }

    fn take_idle(&mut self) -> Vec<Box<dyn crate::transport::Socket>> {
        let mut sockets = Vec::new();
        for (_, idle) in std::mem::take(&mut self.idle) {
            for socket in idle {
                sockets.push(socket.socket);
            }
        }
        sockets
    }
}

impl Client {
    pub(super) async fn close_idle_connections(&self) {
        let sockets = {
            let mut pool = self.pool.lock().await;
            pool.take_idle()
        };
        for socket in sockets {
            self.close_socket(socket).await;
        }
    }

    /// Takes an idle connection or dials a new one.
    ///
    /// The creation timestamp travels with the socket, matching Go's pool TTL,
    /// which is measured from when the connection was opened.
    pub(super) async fn acquire_socket(
        &self,
        address: &str,
        settings: &CallSettings,
    ) -> Result<(Box<dyn crate::transport::Socket>, Instant)> {
        loop {
            let expired = {
                let mut pool = self.pool.lock().await;
                let ttl = pool.ttl;
                match pool.idle.get_mut(address).and_then(Vec::pop) {
                    Some(idle) if idle.created.elapsed() <= ttl => {
                        return Ok((idle.socket, idle.created));
                    }
                    Some(idle) => Some(idle.socket),
                    None => None,
                }
            };
            match expired {
                Some(socket) => self.close_socket(socket).await,
                None => break,
            }
        }
        let socket = self.dial_socket(address, settings).await?;
        Ok((socket, Instant::now()))
    }

    /// Returns a connection to the pool, or closes it like Go's `Release`.
    pub(super) async fn release_socket(
        &self,
        address: &str,
        socket: Box<dyn crate::transport::Socket>,
        created: Instant,
        ok: bool,
        conn_close: bool,
    ) {
        if !ok || conn_close || !socket.reusable() {
            self.close_socket(socket).await;
            return;
        }
        let mut pool = self.pool.lock().await;
        let full = pool
            .idle
            .get(address)
            .is_some_and(|list| list.len() >= pool.size);
        if full {
            drop(pool);
            self.close_socket(socket).await;
            return;
        }
        pool.idle
            .entry(address.to_owned())
            .or_default()
            .push(IdleSocket { socket, created });
    }

    async fn close_socket(&self, mut socket: Box<dyn crate::transport::Socket>) {
        let timeout = self.pool.lock().await.close_timeout;
        let timeout = if timeout.is_zero() {
            Duration::from_secs(1)
        } else {
            timeout
        };
        if tokio::time::timeout(timeout, socket.close()).await.is_err() {
            tracing::debug!("timed out closing a pooled connection");
        }
    }

    /// Dials `address` with Go's separate `DialTimeout`.
    pub(super) async fn dial_socket(
        &self,
        address: &str,
        settings: &CallSettings,
    ) -> Result<Box<dyn crate::transport::Socket>> {
        let timeout = settings.dial_timeout();
        match tokio::time::timeout(timeout, self.transport.dial(address)).await {
            Ok(result) => result,
            Err(_) => Err(Error::timeout(
                "go.micro.client",
                format!("dial {address} timed out after {timeout:?}"),
            )),
        }
    }
}
