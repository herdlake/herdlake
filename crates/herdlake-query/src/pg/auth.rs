//! SCRAM-SHA-256 with the query token as the password, and the parameters
//! reported at startup.
//!
//! The server keeps only the SCRAM verifier (stored key and server key)
//! derived from the token once at startup, never the token. The user name
//! and the database name are not checked. No other method (cleartext, md5)
//! is offered.

use std::collections::HashMap;
use std::fmt;
use std::hash::{BuildHasher, RandomState};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use pgwire::api::ClientInfo;
use pgwire::api::auth::sasl::SASLAuthStartupHandler;
use pgwire::api::auth::sasl::scram::{ScramAuth, ScramSecret, gen_salted_password};
use pgwire::api::auth::{AuthSource, LoginInfo, Password, ServerParameterProvider};
use pgwire::error::{PgWireError, PgWireResult};

use super::compat::PARAMETERS;

const ITERATIONS: usize = 4096;

/// The verifier of the query token.
struct TokenVerifier {
    salt: Vec<u8>,
    stored_key: Vec<u8>,
    server_key: Vec<u8>,
}

impl fmt::Debug for TokenVerifier {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("TokenVerifier(<redacted>)")
    }
}

#[async_trait]
impl AuthSource for TokenVerifier {
    async fn get_password(&self, _login: &LoginInfo) -> PgWireResult<Password> {
        // Only SCRAM asks, and it uses the verifier below.
        Err(PgWireError::InvalidSASLState)
    }

    async fn get_scram_secret(
        &self,
        _login: &LoginInfo,
    ) -> PgWireResult<(ScramSecret, Option<()>)> {
        Ok((
            ScramSecret::Verifier {
                salt: self.salt.clone(),
                iterations: ITERATIONS,
                stored_key: self.stored_key.clone(),
                server_key: self.server_key.clone(),
            },
            None,
        ))
    }
}

/// 16 bytes that differ per process; a SCRAM salt needs to be unique, not
/// secret.
fn salt() -> Vec<u8> {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    let mut out = Vec::with_capacity(16);
    for i in 0..2u8 {
        out.extend_from_slice(&RandomState::new().hash_one((nanos, i)).to_be_bytes());
    }
    out
}

/// The parameters of [`PARAMETERS`], plus the client's application name and
/// user as Postgres reports them.
#[derive(Debug)]
pub(crate) struct Parameters;

impl ServerParameterProvider for Parameters {
    fn server_parameters<C>(&self, client: &C) -> Option<HashMap<String, String>>
    where
        C: ClientInfo,
    {
        let mut out: HashMap<String, String> = PARAMETERS
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect();
        out.insert("IntervalStyle".to_owned(), "postgres".to_owned());
        out.insert("is_superuser".to_owned(), "off".to_owned());
        out.insert("in_hot_standby".to_owned(), "off".to_owned());
        out.insert("default_transaction_read_only".to_owned(), "on".to_owned());
        let meta = client.metadata();
        out.insert(
            "application_name".to_owned(),
            meta.get(pgwire::api::METADATA_APPLICATION_NAME)
                .cloned()
                .unwrap_or_default(),
        );
        if let Some(user) = meta.get(pgwire::api::METADATA_USER) {
            out.insert("session_authorization".to_owned(), user.clone());
        }
        Some(out)
    }
}

/// The startup handler: SCRAM-SHA-256 against `token`.
pub(crate) fn startup_handler(token: &str) -> SASLAuthStartupHandler<Parameters> {
    let salt = salt();
    let salted = gen_salted_password(token, &salt, ITERATIONS);
    let ScramSecret::Verifier {
        salt,
        stored_key,
        server_key,
        ..
    } = ScramSecret::verifier_from_salted_password(salt, salted, ITERATIONS)
    else {
        unreachable!("verifier_from_salted_password returns a verifier")
    };
    let mut scram = ScramAuth::new(Arc::new(TokenVerifier {
        salt,
        stored_key,
        server_key,
    }));
    scram.set_iterations(ITERATIONS);
    SASLAuthStartupHandler::new(Arc::new(Parameters)).with_scram(scram)
}
