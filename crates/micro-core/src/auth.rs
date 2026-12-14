//! Authentication and authorisation primitives.
//!
//! Wire-facing types (`Account`, `Resource`, `Rule`) mirror `go-micro.dev/v5/auth`
//! so tokens stay interchangeable. `noop` is the default; enable the `jwt`
//! feature for HS256/RS256 issue/verify and Rule enforcement.

use std::collections::BTreeMap;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};

#[cfg(feature = "jwt")]
use jsonwebtoken::{Algorithm, DecodingKey, EncodingKey, Header, Validation};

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
    /// Account type, for example `service`.
    #[serde(rename = "type", default)]
    pub kind: String,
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

/// JWT issuer and verifier.
///
/// [`JwtAuth::new`] keeps the HMAC-SHA256 shape used by the original Rust
/// implementation. [`JwtAuth::rs256`] matches Go Micro's JWT plugin: RS256
/// with base64-encoded PEM keys and Go's claim names. Signing and verification
/// delegate to the `jsonwebtoken` crate.
#[cfg(feature = "jwt")]
#[derive(Clone, Debug)]
pub struct JwtAuth {
    mode: JwtMode,
    issuer: String,
    ttl_seconds: i64,
    rules: Vec<Rule>,
}

#[cfg(feature = "jwt")]
#[derive(Clone, Debug)]
enum JwtMode {
    Hmac(Vec<u8>),
    Rsa {
        private_key: String,
        public_key: String,
    },
}

#[cfg(feature = "jwt")]
impl JwtMode {
    fn algorithm(&self) -> Algorithm {
        match self {
            Self::Hmac(_) => Algorithm::HS256,
            Self::Rsa { .. } => Algorithm::RS256,
        }
    }

    fn encoding_key(&self) -> Result<EncodingKey> {
        match self {
            Self::Hmac(secret) => EncodingKey::from_secret(secret).map_err(|err| {
                Error::internal_server_error("go.micro.auth.jwt", format!("HMAC key: {err}"))
            }),
            Self::Rsa { private_key, .. } => {
                let key = key_material(private_key, "RSA private key")?;
                EncodingKey::from_rsa_pem(&key).map_err(|err| {
                    Error::internal_server_error(
                        "go.micro.auth.jwt",
                        format!("invalid RSA private key: {err}"),
                    )
                })
            }
        }
    }

    fn decoding_key(&self) -> Result<DecodingKey> {
        match self {
            Self::Hmac(secret) => DecodingKey::from_secret(secret).map_err(|err| {
                Error::internal_server_error("go.micro.auth.jwt", format!("HMAC key: {err}"))
            }),
            Self::Rsa { public_key, .. } => {
                let key = key_material(public_key, "RSA public key")?;
                DecodingKey::from_rsa_pem(&key).map_err(|err| {
                    Error::internal_server_error(
                        "go.micro.auth.jwt",
                        format!("invalid RSA public key: {err}"),
                    )
                })
            }
        }
    }
}

#[cfg(feature = "jwt")]
#[derive(Debug, Serialize, Deserialize)]
struct Claims {
    #[serde(rename = "type", default)]
    kind: String,
    #[serde(default)]
    scopes: Vec<String>,
    #[serde(default)]
    metadata: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    sub: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    iss: String,
    #[serde(default, skip_serializing_if = "is_zero")]
    exp: i64,
}

#[cfg(feature = "jwt")]
fn is_zero(value: &i64) -> bool {
    *value == 0
}

#[cfg(feature = "jwt")]
impl JwtAuth {
    /// Creates an HS256 issuer using `secret` and `issuer`.
    #[must_use]
    pub fn new(secret: impl Into<Vec<u8>>, issuer: impl Into<String>) -> Self {
        Self {
            mode: JwtMode::Hmac(secret.into()),
            issuer: issuer.into(),
            ttl_seconds: 900,
            rules: Vec::new(),
        }
    }

    /// Creates an RS256 issuer and verifier from Go-style PEM keys.
    ///
    /// `private_key` and `public_key` may be raw PEM or base64-encoded PEM, as
    /// accepted by Go Micro's `auth.PrivateKey` / `auth.PublicKey` options.
    #[must_use]
    pub fn rs256(
        private_key: impl Into<String>,
        public_key: impl Into<String>,
        issuer: impl Into<String>,
    ) -> Self {
        Self {
            mode: JwtMode::Rsa {
                private_key: private_key.into(),
                public_key: public_key.into(),
            },
            issuer: issuer.into(),
            ttl_seconds: 900,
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
            kind: account.kind.clone(),
            scopes: account.scopes.clone(),
            metadata: account.metadata.clone(),
            sub: account.id.clone(),
            iss: self.issuer.clone(),
            exp: now + self.ttl_seconds,
        };
        let header = Header::new(self.mode.algorithm());
        let key = self.mode.encoding_key()?;
        let access_token = jsonwebtoken::encode(&header, &claims, &key)
            .map_err(|err| Error::internal_server_error("go.micro.auth.jwt", err.to_string()))?;
        Ok(Token {
            access_token,
            expiry: claims.exp,
            ..Token::default()
        })
    }

    async fn verify(&self, token: &str) -> Result<Account> {
        let token = token.strip_prefix("Bearer ").unwrap_or(token);
        if token.is_empty() {
            return Err(Error::unauthorized("go.micro.auth.jwt", "missing token"));
        }
        let key = self.mode.decoding_key()?;
        let validation = validation(self.mode.algorithm());
        let claims = jsonwebtoken::decode::<Claims>(token, &key, &validation)
            .map_err(|err| verify_error(&err))?
            .claims;
        if claims.exp != 0 && claims.exp <= crate::util::unix_seconds() {
            return Err(Error::unauthorized("go.micro.auth.jwt", "token expired"));
        }
        Ok(Account {
            id: claims.sub,
            issuer: claims.iss,
            kind: claims.kind,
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
fn validation(algorithm: Algorithm) -> Validation {
    let mut validation = Validation::new(algorithm);
    validation.required_spec_claims.clear();
    validation.validate_exp = false;
    validation.validate_aud = false;
    validation.leeway = 0;
    validation
}

#[cfg(feature = "jwt")]
fn verify_error(error: &jsonwebtoken::errors::Error) -> Error {
    use jsonwebtoken::errors::ErrorKind;

    let detail = match error.kind() {
        ErrorKind::InvalidSignature => "invalid signature".to_owned(),
        ErrorKind::InvalidAlgorithm | ErrorKind::UnsupportedAlgorithm => {
            "unsupported JWT algorithm".to_owned()
        }
        ErrorKind::InvalidToken => "malformed token".to_owned(),
        _ => error.to_string(),
    };
    Error::unauthorized("go.micro.auth.jwt", detail)
}

#[cfg(feature = "jwt")]
fn key_material(value: &str, label: &str) -> Result<Vec<u8>> {
    let trimmed = value.trim();
    if trimmed.contains("-----BEGIN") {
        return Ok(trimmed.as_bytes().to_vec());
    }
    let compact: String = trimmed
        .chars()
        .filter(|character| !character.is_ascii_whitespace())
        .collect();
    base64::Engine::decode(&base64::engine::general_purpose::STANDARD, compact).map_err(|err| {
        Error::internal_server_error("go.micro.auth.jwt", format!("invalid {label}: {err}"))
    })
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

    fn rsa_keys() -> (String, String) {
        use base64::Engine as _;
        use rsa::{
            RsaPrivateKey,
            pkcs1::{EncodeRsaPrivateKey as _, LineEnding},
            pkcs8::EncodePublicKey as _,
        };

        static KEYS: std::sync::OnceLock<(String, String)> = std::sync::OnceLock::new();
        KEYS.get_or_init(|| {
            let private =
                RsaPrivateKey::new(&mut rsa::rand_core::OsRng, 2048).expect("RSA private key");
            let private_pem = private
                .to_pkcs1_pem(LineEnding::LF)
                .expect("private PEM")
                .to_string();
            let public_pem = private
                .to_public_key()
                .to_public_key_pem(LineEnding::LF)
                .expect("public PEM");
            (
                base64::engine::general_purpose::STANDARD.encode(private_pem),
                base64::engine::general_purpose::STANDARD.encode(public_pem),
            )
        })
        .clone()
    }

    fn rsa_jwt(issuer: &str) -> JwtAuth {
        let (private_key, public_key) = rsa_keys();
        JwtAuth::rs256(private_key, public_key, issuer)
    }

    fn payload(token: &str) -> serde_json::Value {
        use base64::Engine as _;

        let segment = token.split('.').nth(1).expect("payload");
        let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .decode(segment)
            .expect("payload base64");
        serde_json::from_slice(&bytes).expect("payload JSON")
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
    async fn rs256_tokens_use_go_claims_and_keys() {
        let auth = rsa_jwt("go.micro.auth");
        let account = Account {
            id: "alice".to_owned(),
            kind: "service".to_owned(),
            scopes: vec!["admin".to_owned()],
            metadata: BTreeMap::from([("team".to_owned(), "platform".to_owned())]),
            ..Account::default()
        };
        let token = auth.generate(&account).await.expect("token");
        let header = jsonwebtoken::decode_header(&token.access_token).expect("header");
        assert_eq!(header.alg, jsonwebtoken::Algorithm::RS256);
        assert_eq!(header.typ.as_deref(), Some("JWT"));
        let payload = payload(&token.access_token);
        assert_eq!(payload["type"], "service");
        assert_eq!(payload["sub"], "alice");
        assert_eq!(payload["iss"], "go.micro.auth");
        assert_eq!(payload["scopes"][0], "admin");
        assert_eq!(payload["metadata"]["team"], "platform");
        assert!(payload.get("iat").is_none());
        let now = crate::util::unix_seconds();
        assert!((890..=900).contains(&(token.expiry - now)));

        let verified = auth.verify(&token.access_token).await.expect("verify");
        assert_eq!(verified.id, "alice");
        assert_eq!(verified.kind, "service");
        assert_eq!(verified.issuer, "go.micro.auth");
        assert_eq!(verified.scopes, vec!["admin"]);
    }

    #[tokio::test]
    async fn rs256_does_not_require_the_configured_issuer() {
        let auth = rsa_jwt("issuer-a");
        let token = auth
            .generate(&Account {
                id: "alice".to_owned(),
                ..Account::default()
            })
            .await
            .expect("token");

        let verifier = rsa_jwt("issuer-b");
        let verified = verifier
            .verify(&token.access_token)
            .await
            .expect("Go does not enforce iss");
        assert_eq!(verified.issuer, "issuer-a");
    }

    #[tokio::test]
    async fn rejects_tampered_rs256_tokens() {
        let auth = rsa_jwt("go.micro.auth");
        let token = auth
            .generate(&Account {
                id: "alice".to_owned(),
                ..Account::default()
            })
            .await
            .expect("token");
        let parts: Vec<&str> = token.access_token.split('.').collect();
        let mut payload = parts[1].to_owned();
        if let Some(last) = payload.pop() {
            payload.push(if last == 'A' { 'B' } else { 'A' });
        }
        let rebuilt = format!("{}.{payload}.{}", parts[0], parts[2]);
        assert!(auth.verify(&rebuilt).await.is_err());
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
        let error = auth.verify("not-a-token").await.expect_err("malformed");
        assert_eq!(error.detail, "malformed token");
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
