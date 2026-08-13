use serde::{Deserialize, Serialize};
use worker::*;

/// A Durable Object's behavior is defined in an exported Rust struct.
#[durable_object]
pub struct MyDurableObject {
    state: State,
}

impl DurableObject for MyDurableObject {
    /// The constructor is invoked once upon creation of the Durable Object, i.e. the first call to
    /// `DurableObjectNamespace::get_by_name` for a given identifier.
    fn new(state: State, _env: Env) -> Self {
        state
            .storage()
            .sql()
            .exec(
                "CREATE TABLE IF NOT EXISTS test (
					id BLOB(20) PRIMARY KEY,
					balance BLOB(16) NOT NULL DEFAULT (x'00000000000000000000000000000000')
				);",
                None,
            )
            .expect("failed to create test table");

        Self { state }
    }

    /// The Durable Object exposes routes over `fetch`, since arbitrary Rust methods can't be
    /// invoked directly as RPC from a Worker the way JavaScript Durable Object methods can.
    async fn fetch(&self, mut req: Request) -> Result<Response> {
        match self.route(&mut req).await {
            Ok(resp) => Ok(resp),
            Err(err) => err.into_response(),
        }
    }
}

impl MyDurableObject {
    async fn route(&self, req: &mut Request) -> Result<Response, Error> {
        let path = req.path();
        let segments: Vec<&str> = path.trim_matches('/').split('/').collect();

        match (req.method(), segments.as_slice()) {
            (Method::Get, ["hello", name]) => Ok(Response::ok(self.say_hello(name))?),

            (Method::Get, ["balance", id]) => {
                let id = decode_id(id)?;
                let balance = self.get_balance(&id)?;
                Ok(Response::from_json(&BalanceResponse { balance: balance.to_string() })?)
            }

            (Method::Post, ["balance", id, "increment"]) => {
                let id = decode_id(id)?;
                let body: IncrementRequest = req.json().await?;
                let amount: u128 = body.amount.parse().map_err(Error::InvalidAmount)?;
                let balance = self.inc_balance(&id, amount)?;
                Ok(Response::from_json(&BalanceResponse { balance: balance.to_string() })?)
            }

            _ => Err(Error::NotFound),
        }
    }

    /// Returns a greeting for the given name.
    fn say_hello(&self, name: &str) -> String {
        format!("Hi, {name}!")
    }

    /// Looks up the balance for the given account id.
    ///
    /// Returns 0 if the account has no row yet.
    fn get_balance(&self, id: &[u8]) -> Result<u128, Error> {
        let mut rows = self
            .state
            .storage()
            .sql()
            .exec("SELECT balance FROM test WHERE id = ?", vec![SqlStorageValue::Blob(id.to_vec())])?
            .raw();

        let Some(row) = rows.next() else {
            return Ok(0);
        };

        match row?.first() {
            Some(SqlStorageValue::Blob(bytes)) => Ok(u128::from_be_bytes(
                bytes.as_slice().try_into().map_err(|_| Error::InvalidBalanceBlob)?,
            )),
            _ => Err(Error::InvalidBalanceColumn),
        }
    }

    /// Adds the given amount to an account's balance, creating the account if needed.
    fn inc_balance(&self, id: &[u8], amount: u128) -> Result<u128, Error> {
        let balance = self.get_balance(id)?.checked_add(amount).ok_or(Error::BalanceOverflow)?;

        self.state.storage().sql().exec(
            "INSERT INTO test (id, balance) VALUES (?, ?) ON CONFLICT(id) DO UPDATE SET balance = excluded.balance",
            vec![SqlStorageValue::Blob(id.to_vec()), SqlStorageValue::Blob(balance.to_be_bytes().to_vec())],
        )?;

        Ok(balance)
    }
}

fn decode_id(id: &str) -> Result<Vec<u8>, Error> {
    let bytes = hex::decode(id)?;
    if bytes.len() != 20 {
        return Err(Error::InvalidIdLength{found: bytes.len()});
    }
    Ok(bytes)
}

/// Errors that can occur while handling a request, each carrying the HTTP status it should
/// be reported as.
#[derive(Debug, thiserror::Error)]
enum Error {
    #[error("not found")]
    NotFound,
    #[error("id must be hex encoded")]
    InvalidId(#[from] hex::FromHexError),
    #[error("id must be 20 bytes: {found} provided")]
    InvalidIdLength { 
        found: usize,
    },
    #[error("amount must be a base-10 u128")]
    InvalidAmount(#[source] std::num::ParseIntError),
    #[error("balance overflow")]
    BalanceOverflow,
    #[error("balance blob was not 16 bytes")]
    InvalidBalanceBlob,
    #[error("balance column was not a blob")]
    InvalidBalanceColumn,
    #[error(transparent)]
    Worker(#[from] worker::Error),
}

impl Error {
    fn status_code(&self) -> u16 {
        match self {
            Error::InvalidId(_) | Error::InvalidIdLength { .. } | Error::InvalidAmount(_) => 400,
            Error::NotFound => 404,
            Error::BalanceOverflow | Error::InvalidBalanceBlob | Error::InvalidBalanceColumn | Error::Worker(_) => {
                500
            }
        }
    }
}

trait IntoResponse {
    fn into_response(self) -> Result<Response>;
}

impl IntoResponse for Error {
    fn into_response(self) -> Result<Response> {
        Response::error(self.to_string(), self.status_code())
    }
}

#[derive(Deserialize)]
struct IncrementRequest {
    amount: String,
}

#[derive(Serialize)]
struct BalanceResponse {
    balance: String,
}

/// This is the standard fetch handler for a Cloudflare Worker
#[event(fetch)]
async fn fetch(req: Request, env: Env, _ctx: Context) -> Result<Response> {
    // Create a stub to open a communication channel with the Durable Object
    // instance named "foo".
    //
    // Requests from all Workers to the Durable Object instance named "foo"
    // will go to a single remote Durable Object instance.
    let stub = env.durable_object("MY_DURABLE_OBJECT")?.get_by_name("foo")?;

    // Call the `say_hello` route on the stub to invoke the method on
    // the remote Durable Object instance.
    stub.fetch_with_request(req).await
    // stub.fetch_with_str("http://do/{}", req.path()).await
}
