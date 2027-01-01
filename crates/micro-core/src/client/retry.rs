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

/// Whether `err` should be retried under Go's client policy.
///
/// Retries timeouts (408) and transport-level 503s. Application 503s carried in
/// `Micro-Error` keep their service id and are not retried.
fn is_retryable(err: &Error) -> bool {
    if err.code == 408 {
        return true;
    }
    err.code == 503
        && (err.id.starts_with("go.micro.transport")
            || err.id == "go.micro.client"
            || err.id == "go.micro.io")
}

impl Client {
    /// Runs `operation` until it succeeds, a non-retryable error occurs, or the
    /// overall deadline passes.
    ///
    /// Only the overall request deadline bounds each attempt. Dialing uses
    /// [`CallSettings::dial_timeout`] separately; `connection_timeout` is the
    /// peer `Timeout` header, not a wall-clock cap on the whole attempt.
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
            let result = match tokio::time::timeout(remaining, run()).await {
                Ok(result) => result,
                Err(_) => Err(self.timeout_error(ctx, service, endpoint, settings)),
            };
            match result {
                Ok(value) => return Ok(value),
                Err(err) if is_retryable(&err) && attempt < policy.retries => {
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

#[cfg(test)]
mod tests {
    use super::is_retryable;
    use crate::errors::Error;

    #[test]
    fn retries_timeouts_and_transport_unavailable() {
        assert!(is_retryable(&Error::timeout("go.micro.client", "slow")));
        assert!(is_retryable(&Error::service_unavailable(
            "go.micro.transport.http",
            "connection reset"
        )));
        assert!(is_retryable(&Error::service_unavailable(
            "go.micro.client",
            "dial failed"
        )));
    }

    #[test]
    fn does_not_retry_application_unavailable_or_other_errors() {
        assert!(!is_retryable(&Error::service_unavailable(
            "payments",
            "maintenance"
        )));
        assert!(!is_retryable(&Error::internal_server_error(
            "go.micro.transport.http",
            "boom"
        )));
        assert!(!is_retryable(&Error::not_found(
            "go.micro.transport.http",
            "missing"
        )));
    }
}
