//! Authentication and authorisation primitives.
//!
//! Wire-facing types (`Account`, `Resource`, `Rule`) mirror `go-micro.dev/v5/auth`
//! so tokens stay interchangeable. `noop` is the default; enable the `jwt`
//! feature for HS256 issue/verify and Rule enforcement.

use std::collections::BTreeMap;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};

use crate::{
    errors::{Error, Result},
    server::{Handler, wrapper::HandlerWrapper},
};

/// An authenticated account.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Account {
    /// Account id.
    pub id: String,
    /// Issuer that created the account.
    pub issuer: String,
    /// Shared secret (never serialized over the wire by the framework).
    #[serde(skip_serializing_if = "String::is_empty", default)]
    pub secret: String,
    /// Arbitrary scopes.
    #[serde(default)]
    pub scopes: Vec<String>,
    /// Free-form metadata.
    #[serde(default)]
    pub metadata: BTreeMap<String, String>,
}

/// A signed token bound to an account.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Token {
    /// Raw token string.
    pub access_token: String,
    /// Refresh token, when the issuer provides one.
    #[serde(default)]
    pub refresh_token: String,
    /// Unix expiry, seconds.
    #[serde(default)]
    pub expiry: i64,
}

/// A resource addressed by an auth rule.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Resource {
    /// Resource name, usually the service name.
    pub name: String,
    /// Resource type (`service`, `endpoint`, ...).
    #[serde(rename = "type", default)]
    pub kind: String,
    /// Endpoint within the resource.
    #[serde(default)]
    pub endpoint: String,
}

/// An authorisation rule.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Rule {
    /// Rule id.
    pub id: String,
    /// Rule scope (`*`, `service`, ...).
    pub scope: String,
    /// Resource the rule protects.
    pub resource: Resource,
    /// Access level (`read`, `write`, `*`).
    pub access: String,
    /// Priority; higher wins.
    pub priority: i32,
}

/// The auth provider interface.
#[async_trait]
pub trait Auth: Send + Sync + 'static {
    /// Generates a token for an account.
    async fn generate(&self, account: &Account) -> Result<Token>;
    /// Verifies and decodes a token.
    async fn verify(&self, token: &str) -> Result<Account>;
    /// Returns the rules applicable to an account.
    async fn rules(&self, account: &Account) -> Result<Vec<Rule>>;
    /// Verifies an account may use a resource at the requested access level.
    async fn verify_rule(&self, account: &Account, resource: &Resource, access: &str)
    -> Result<()>;
    /// Driver name.
    fn string(&self) -> String;
}

/// Permissive default provider.
#[derive(Clone, Debug, Default)]
pub struct NoopAuth;

#[async_trait]
impl Auth for NoopAuth {
    async fn generate(&self, account: &Account) -> Result<Token> {
        Ok(Token {
            access_token: account.id.clone(),
            ..Token::default()
        })
    }

    async fn verify(&self, token: &str) -> Result<Account> {
        if token.is_empty() {
            return Err(Error::unauthorized("go.micro.auth", "missing token"));
        }
        Ok(Account {
            id: token.to_owned(),
            issuer: "noop".to_owned(),
            ..Account::default()
        })
    }

    async fn rules(&self, _account: &Account) -> Result<Vec<Rule>> {
        Ok(Vec::new())
    }

    async fn verify_rule(
        &self,
        _account: &Account,
        _resource: &Resource,
        _access: &str,
    ) -> Result<()> {
        Ok(())
    }

    fn string(&self) -> String {
        "noop".to_owned()
    }
}

/// Builds a handler wrapper that authenticates `Authorization` / `Micro-Auth`
/// and enforces a [`Rule`].
///
/// Missing or invalid tokens produce 401; a valid account without a matching
/// rule produces 403. The authenticated account is attached to the context
/// passed to the inner handler.
#[must_use]
pub fn handler_wrapper<A: Auth>(
    auth: std::sync::Arc<A>,
    resource: Resource,
    access: impl Into<String>,
) -> HandlerWrapper {
    let access = access.into();
    std::sync::Arc::new(move |inner: std::sync::Arc<dyn Handler>| {
        std::sync::Arc::new(AuthHandler {
            inner,
            auth: std::sync::Arc::clone(&auth),
            resource: resource.clone(),
            access: access.clone(),
        }) as std::sync::Arc<dyn Handler>
    })
}

struct AuthHandler<A> {
    inner: std::sync::Arc<dyn Handler>,
    auth: std::sync::Arc<A>,
    resource: Resource,
    access: String,
}

#[async_trait]
impl<A: Auth> Handler for AuthHandler<A> {
    fn endpoint(&self) -> &str {
        self.inner.endpoint()
    }

    async fn handle(&self, ctx: crate::Context, request: bytes::Bytes) -> Result<bytes::Bytes> {
        let raw = ctx
            .value("Authorization")
            .or_else(|| ctx.value("Micro-Auth"))
            .ok_or_else(|| Error::unauthorized("go.micro.auth", "missing token"))?;
        let token = raw.strip_prefix("Bearer ").unwrap_or(raw);
        let account = self.auth.verify(token).await?;
        self.auth
            .verify_rule(&account, &self.resource, &self.access)
            .await?;
        self.inner.handle(ctx.with_account(account), request).await
    }
}

/// HS256 JWT issuer and verifier.
#[cfg(feature = "jwt")]
#[derive(Clone, Debug)]
pub struct JwtAuth {
    secret: Vec<u8>,
    issuer: String,
    ttl_seconds: i64,
    rules: Vec<Rule>,
}

#[cfg(feature = "jwt")]
#[derive(Debug, Serialize, Deserialize)]
struct Claims {
    sub: String,
    iss: String,
    exp: i64,
    iat: i64,
    #[serde(default)]
    scopes: Vec<String>,
    #[serde(default)]
    metadata: BTreeMap<String, String>,
}

#[cfg(feature = "jwt")]
impl JwtAuth {
    /// Creates an issuer using `secret` and `issuer`.
    #[must_use]
    pub fn new(secret: impl Into<Vec<u8>>, issuer: impl Into<String>) -> Self {
        Self {
            secret: secret.into(),
            issuer: issuer.into(),
            ttl_seconds: 3600,
            rules: Vec::new(),
        }
    }

    /// Sets token lifetime in seconds.
    #[must_use]
    pub fn with_ttl(mut self, seconds: i64) -> Self {
        self.ttl_seconds = seconds.max(1);
        self
    }

    /// Adds authorisation rules returned by [`Auth::rules`].
    #[must_use]
    pub fn with_rules(mut self, rules: Vec<Rule>) -> Self {
        self.rules = rules;
        self
    }

    /// Issuer name.
    #[must_use]
    pub fn issuer(&self) -> &str {
        &self.issuer
    }
}

#[cfg(feature = "jwt")]
#[async_trait]
impl Auth for JwtAuth {
    async fn generate(&self, account: &Account) -> Result<Token> {
        let now = crate::util::unix_seconds();
        let claims = Claims {
            sub: account.id.clone(),
            iss: self.issuer.clone(),
            exp: now + self.ttl_seconds,
            iat: now,
            scopes: account.scopes.clone(),
            metadata: account.metadata.clone(),
        };
        let header = encode_segment(&serde_json::json!({
            "alg": "HS256",
            "typ": "JWT"
        }))?;
        let payload = encode_segment(&claims)?;
        let signing_input = format!("{header}.{payload}");
        let signature = base64::Engine::encode(
            &base64::engine::general_purpose::URL_SAFE_NO_PAD,
            self.sign(&signing_input)?,
        );
        let token = format!("{signing_input}.{signature}");
        Ok(Token {
            access_token: token,
            expiry: claims.exp,
            ..Token::default()
        })
    }

    async fn verify(&self, token: &str) -> Result<Account> {
        let token = token.strip_prefix("Bearer ").unwrap_or(token);
        if token.is_empty() {
            return Err(Error::unauthorized("go.micro.auth.jwt", "missing token"));
        }
        let mut parts = token.split('.');
        let (Some(header_segment), Some(payload_segment), Some(signature), None) =
            (parts.next(), parts.next(), parts.next(), parts.next())
        else {
            return Err(Error::unauthorized("go.micro.auth.jwt", "malformed token"));
        };
        let header: serde_json::Value = decode_segment(header_segment)?;
        if header.get("alg").and_then(serde_json::Value::as_str) != Some("HS256") {
            return Err(Error::unauthorized(
                "go.micro.auth.jwt",
                "unsupported JWT algorithm",
            ));
        }
        let signing_input = format!("{header_segment}.{payload_segment}");
        let signature =
            base64::Engine::decode(&base64::engine::general_purpose::URL_SAFE_NO_PAD, signature)
                .map_err(|err| Error::unauthorized("go.micro.auth.jwt", err.to_string()))?;
        self.verify_signature(&signing_input, &signature)?;
        let claims: Claims = decode_segment(payload_segment)?;
        if claims.iss != self.issuer {
            return Err(Error::unauthorized(
                "go.micro.auth.jwt",
                "unexpected issuer",
            ));
        }
        if claims.exp <= crate::util::unix_seconds() {
            return Err(Error::unauthorized("go.micro.auth.jwt", "token expired"));
        }
        Ok(Account {
            id: claims.sub,
            issuer: claims.iss,
            scopes: claims.scopes,
            metadata: claims.metadata,
            ..Account::default()
        })
    }

    async fn rules(&self, _account: &Account) -> Result<Vec<Rule>> {
        Ok(self.rules.clone())
    }

    async fn verify_rule(
        &self,
        account: &Account,
        resource: &Resource,
        access: &str,
    ) -> Result<()> {
        let allowed = self.rules.iter().any(|rule| {
            (rule.scope == "*"
                || rule.scope == account.id
                || account.scopes.iter().any(|scope| scope == &rule.scope))
                && (rule.resource.name == "*" || rule.resource.name == resource.name)
                && (rule.resource.kind.is_empty() || rule.resource.kind == resource.kind)
                && (rule.resource.endpoint.is_empty()
                    || rule.resource.endpoint == resource.endpoint)
                && (rule.access == "*" || rule.access == access)
        });
        if allowed {
            Ok(())
        } else {
            Err(Error::forbidden(
                "go.micro.auth.jwt",
                format!(
                    "account {} may not {} {}/{}",
                    account.id, access, resource.name, resource.endpoint
                ),
            ))
        }
    }

    fn string(&self) -> String {
        "jwt".to_owned()
    }
}

#[cfg(feature = "jwt")]
impl JwtAuth {
    fn sign(&self, signing_input: &str) -> Result<Vec<u8>> {
        use hmac::Mac as _;
        let mut mac = hmac::Hmac::<sha2::Sha256>::new_from_slice(&self.secret).map_err(|err| {
            Error::internal_server_error("go.micro.auth.jwt", format!("HMAC key: {err}"))
        })?;
        mac.update(signing_input.as_bytes());
        Ok(mac.finalize().into_bytes().to_vec())
    }

    fn verify_signature(&self, signing_input: &str, signature: &[u8]) -> Result<()> {
        use hmac::Mac as _;
        let mut mac = hmac::Hmac::<sha2::Sha256>::new_from_slice(&self.secret).map_err(|err| {
            Error::internal_server_error("go.micro.auth.jwt", format!("HMAC key: {err}"))
        })?;
        mac.update(signing_input.as_bytes());
        mac.verify_slice(signature)
            .map_err(|_| Error::unauthorized("go.micro.auth.jwt", "invalid signature"))
    }
}

#[cfg(feature = "jwt")]
fn encode_segment<T: Serialize>(value: &T) -> Result<String> {
    let bytes = serde_json::to_vec(value)
        .map_err(|err| Error::internal_server_error("go.micro.auth.jwt", err.to_string()))?;
    Ok(base64::Engine::encode(
        &base64::engine::general_purpose::URL_SAFE_NO_PAD,
        bytes,
    ))
}

#[cfg(feature = "jwt")]
fn decode_segment<T: serde::de::DeserializeOwned>(segment: &str) -> Result<T> {
    let bytes = base64::Engine::decode(&base64::engine::general_purpose::URL_SAFE_NO_PAD, segment)
        .map_err(|err| Error::unauthorized("go.micro.auth.jwt", err.to_string()))?;
    serde_json::from_slice(&bytes)
        .map_err(|err| Error::unauthorized("go.micro.auth.jwt", err.to_string()))
}

#[cfg(all(test, feature = "jwt"))]
mod tests {
    use super::*;

    fn jwt() -> JwtAuth {
        JwtAuth::new(b"test-secret".to_vec(), "rust-micro-test").with_rules(vec![Rule {
            id: "read-greeter".to_owned(),
            scope: "user".to_owned(),
            resource: Resource {
                name: "greeter".to_owned(),
                kind: "service".to_owned(),
                endpoint: "Greeter.Hello".to_owned(),
            },
            access: "read".to_owned(),
            priority: 0,
        }])
    }

    #[tokio::test]
    async fn signs_and_verifies_tokens() {
        let auth = jwt();
        let account = Account {
            id: "alice".to_owned(),
            scopes: vec!["user".to_owned()],
            ..Account::default()
        };
        let token = auth.generate(&account).await.expect("token");
        assert!(token.expiry > 0);
        let verified = auth.verify(&token.access_token).await.expect("verify");
        assert_eq!(verified.id, "alice");
        assert_eq!(verified.scopes, vec!["user"]);
    }

    #[tokio::test]
    async fn enforces_rules() {
        let auth = jwt();
        let account = Account {
            id: "alice".to_owned(),
            scopes: vec!["user".to_owned()],
            ..Account::default()
        };
        let allowed = Resource {
            name: "greeter".to_owned(),
            kind: "service".to_owned(),
            endpoint: "Greeter.Hello".to_owned(),
        };
        auth.verify_rule(&account, &allowed, "read")
            .await
            .expect("allowed");
        assert!(auth.verify_rule(&account, &allowed, "write").await.is_err());
    }

    #[tokio::test]
    async fn rejects_tampered_tokens() {
        let auth = jwt();
        assert!(auth.verify("not-a-token").await.is_err());
    }
}

#[cfg(test)]
mod wrapper_tests {
    use super::*;
    use crate::server::HandlerFunc;

    #[tokio::test]
    async fn auth_wrapper_requires_and_propagates_an_account() {
        let auth = std::sync::Arc::new(NoopAuth);
        let resource = Resource {
            name: "greeter".to_owned(),
            kind: "service".to_owned(),
            endpoint: "Greeter.Hello".to_owned(),
        };
        let wrapper = handler_wrapper(auth, resource, "read");
        let base = std::sync::Arc::new(HandlerFunc::new(
            "Greeter.Hello",
            |ctx: crate::Context, _body: bytes::Bytes| async move {
                Ok(bytes::Bytes::from(ctx.account().map_or_else(
                    || "anonymous".to_owned(),
                    |account| account.id.clone(),
                )))
            },
        )) as std::sync::Arc<dyn Handler>;
        let handler = wrapper(base);

        let error = handler
            .handle(crate::Context::new("1"), bytes::Bytes::new())
            .await
            .expect_err("missing token");
        assert_eq!(error.code, 401);

        let mut ctx = crate::Context::new("2");
        ctx.set_value("Authorization", "Bearer alice");
        let body = handler
            .handle(ctx, bytes::Bytes::new())
            .await
            .expect("authorized");
        assert_eq!(body, bytes::Bytes::from("alice"));
    }
}
