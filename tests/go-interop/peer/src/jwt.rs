use std::collections::BTreeMap;

use rust_micro::core::auth::{Account, Auth, JwtAuth};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mode = std::env::args().nth(1).unwrap_or_default();
    let private_key = std::env::var("JWT_PRIVATE_KEY")?;
    let public_key = std::env::var("JWT_PUBLIC_KEY")?;
    let auth = JwtAuth::rs256(private_key, public_key, "go.micro.auth");

    match mode.as_str() {
        "verify" => {
            let token = std::env::var("JWT_TOKEN")?;
            let account = auth.verify(&token).await?;
            println!(
                "{}",
                serde_json::json!({
                    "id": account.id,
                    "kind": account.kind,
                    "issuer": account.issuer,
                    "scopes": account.scopes,
                    "metadata": account.metadata,
                })
            );
        }
        "generate" => {
            let account = Account {
                id: "rust-alice".to_owned(),
                kind: "service".to_owned(),
                issuer: "go.micro.auth".to_owned(),
                scopes: vec!["admin".to_owned()],
                metadata: BTreeMap::from([("team".to_owned(), "platform".to_owned())]),
                ..Account::default()
            };
            let token = auth.generate(&account).await?;
            print!("{}", token.access_token);
        }
        other => return Err(format!("unknown JWT mode {other}").into()),
    }

    Ok(())
}
