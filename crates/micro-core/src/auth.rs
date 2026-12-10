//! Authentication and authorisation primitives.
//!
//! Wire-facing types (`Account`, `Resource`, `Rule`) mirror `go-micro.dev/v5/auth`
//! so tokens stay interchangeable. The `jwt` driver arrives in M3; `noop` is the
//! default and lets every request through.

use std::collections::BTreeMap;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};

use crate::errors::{Error, Result};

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
