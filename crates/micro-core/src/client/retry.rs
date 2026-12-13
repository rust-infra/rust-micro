use std::{
    future::Future,
    time::{Duration, Instant},
};

use crate::{
    context::Context,
    errors::{Error, Result},
    util::go_backoff,
};

use super::{CallSettings, Client};

/// Retry limits for one call path.
pub(super) struct RetryPolicy {
    pub(super) retries: usize,
    pub(super) operation: &'static str,
}

impl Client {
    /// Runs `operation` until it succeeds, a non-408 error occurs, or the
    /// overall deadline passes.
    pub(super) async fn with_retry<T, F, Fut>(
        &self,
        ctx: &Context,
        service: &str,
        endpoint: &str,
        settings: &CallSettings,
        policy: RetryPolicy,
        mut run: F,
    ) -> Result<T>
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = Result<T>>,
    {
        let deadline = self.deadline(ctx, service, endpoint, settings)?;
        let connection_timeout = settings.connection_timeout();
        let mut attempt = 0;
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(self.timeout_error(ctx, service, endpoint, settings));
            }
            if attempt > 0 {
                tokio::time::sleep(go_backoff(attempt).min(remaining)).await;
                if Instant::now() >= deadline {
                    return Err(self.timeout_error(ctx, service, endpoint, settings));
                }
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            let result = match tokio::time::timeout(remaining.min(connection_timeout), run()).await
            {
                Ok(result) => result,
                Err(_) => Err(self.timeout_error(ctx, service, endpoint, settings)),
            };
            match result {
                Ok(value) => return Ok(value),
                Err(err) if err.code == 408 && attempt < policy.retries => {
                    attempt += 1;
                    tracing::warn!(
                        code = err.code,
                        attempt,
                        operation = policy.operation,
                        "retrying request"
                    );
                }
                Err(err) => return Err(err),
            }
        }
    }

    fn deadline(
        &self,
        ctx: &Context,
        service: &str,
        endpoint: &str,
        settings: &CallSettings,
    ) -> Result<Instant> {
        Instant::now()
            .checked_add(self.timeout_for(ctx, settings)?)
            .ok_or_else(|| self.timeout_error(ctx, service, endpoint, settings))
    }
    fn timeout_for(&self, ctx: &Context, settings: &CallSettings) -> Result<Duration> {
        match ctx.remaining() {
            Some(remaining) if remaining.is_zero() => {
                Err(self.timeout_error(ctx, "", "", settings))
            }
            Some(remaining) => Ok(remaining.min(settings.timeout)),
            None => Ok(settings.timeout),
        }
    }

    fn timeout_error(
        &self,
        ctx: &Context,
        service: &str,
        endpoint: &str,
        settings: &CallSettings,
    ) -> Error {
        Error::timeout(
            "go.micro.client",
            format!(
                "call {service}.{endpoint} timed out (client timeout {:?}, remaining {:?})",
                settings.timeout,
                ctx.remaining()
            ),
        )
    }
}
