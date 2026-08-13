use serde::{Deserialize, Serialize};
use worker::*;

/// A 20-byte account address.
///
/// Its canonical lowercase hex encoding doubles as the Durable Object name, which is what lets
/// every account get its own object without a routing table.
#[derive(Clone, Copy)]
struct Address([u8; 20]);

impl Address {
    /// Parses an address, accepting an optional `0x` prefix and hex digits in any case.
    fn parse(s: &str) -> Result<Self, Error> {
        let digits = s.strip_prefix("0x").or_else(|| s.strip_prefix("0X")).unwrap_or(s);
        if digits.len() != 40 {
            return Err(Error::InvalidAddressLength { found: digits.len() });
        }

        let mut bytes = [0u8; 20];
        hex::decode_to_slice(digits, &mut bytes)?;
        Ok(Self(bytes))
    }

    /// The Durable Object name for this address.
    ///
    /// Always lowercase. Hex decoding is case-insensitive but object names are compared as raw
    /// strings, so without normalizing here the same account written two ways would land on two
    /// different objects.
    fn name(&self) -> String {
        hex::encode(self.0)
    }
}

/// A single account's balance. One Durable Object per address.
#[durable_object]
pub struct MyDurableObject {
    state: State,
}

impl DurableObject for MyDurableObject {
    /// Runs every time the object is brought into memory — on first use and again after each
    /// eviction — not once per account. `sql().exec()` is synchronous, so no request can observe a
    /// half-built schema.
    fn new(state: State, _env: Env) -> Self {
        state
            .storage()
            .sql()
            .exec(
                "CREATE TABLE IF NOT EXISTS account (
					id INTEGER PRIMARY KEY CHECK (id = 0),
					address BLOB(20) NOT NULL,
					balance BLOB(16) NOT NULL
				);",
                None,
            )
            .expect("failed to create account table");

        Self { state }
    }

    /// The Durable Object exposes routes over `fetch`, since arbitrary Rust methods can't be
    /// invoked directly as RPC from a Worker the way JavaScript Durable Object methods can.
    ///
    /// These routes are reachable only through a stub, never directly from the internet.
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

        // The address still appears in the forwarded path, but it is what routed the request to
        // this object in the first place, so there is nothing left to check against.
        match (req.method(), segments.as_slice()) {
            (Method::Get, ["balance", _]) => {
                let balance = self.balance()?;
                Ok(Response::from_json(&BalanceResponse { balance: balance.to_string() })?)
            }

            (Method::Post, ["balance", _, "increment"]) => {
                let body: IncrementRequest = req.json().await?;
                let amount: u128 = body.amount.parse().map_err(Error::InvalidAmount)?;
                let balance = self.increment(amount)?;
                Ok(Response::from_json(&BalanceResponse { balance: balance.to_string() })?)
            }

            // Answers "which account is this object?" for a stub opened from a bare object ID.
            (Method::Get, ["address"]) => {
                let (address, _) = self.row()?.ok_or(Error::NotFound)?;
                Ok(Response::from_json(&AddressResponse { address: hex::encode(address) })?)
            }

            _ => Err(Error::NotFound),
        }
    }

    /// This account's balance, or 0 if it has never been written to.
    fn balance(&self) -> Result<u128, Error> {
        Ok(self.row()?.map(|(_, balance)| balance).unwrap_or(0))
    }

    /// Adds `amount` to the balance, materializing the account row on first use.
    fn increment(&self, amount: u128) -> Result<u128, Error> {
        let balance = self.balance()?.checked_add(amount).ok_or(Error::BalanceOverflow)?;

        self.state.storage().sql().exec(
            "INSERT INTO account (id, address, balance) VALUES (0, ?, ?)
			ON CONFLICT(id) DO UPDATE SET balance = excluded.balance",
            vec![
                SqlStorageValue::Blob(self.address()?.0.to_vec()),
                SqlStorageValue::Blob(balance.to_be_bytes().to_vec()),
            ],
        )?;

        Ok(balance)
    }

    /// Reads the single account row, or `None` if this object has never been written to.
    fn row(&self) -> Result<Option<(Vec<u8>, u128)>, Error> {
        let mut rows = self
            .state
            .storage()
            .sql()
            .exec("SELECT address, balance FROM account WHERE id = 0", None)?
            .raw();

        let Some(row) = rows.next() else {
            return Ok(None);
        };
        let row = row?;

        let (Some(SqlStorageValue::Blob(address)), Some(SqlStorageValue::Blob(balance))) =
            (row.first(), row.get(1))
        else {
            return Err(Error::InvalidAccountRow);
        };

        let balance = u128::from_be_bytes(
            balance.as_slice().try_into().map_err(|_| Error::InvalidBalanceBlob)?,
        );

        Ok(Some((address.clone(), balance)))
    }

    /// The address this object was addressed by, recovered from its own name.
    ///
    /// Persisted alongside the balance because the mapping is otherwise one-way: names are hashed
    /// into object IDs, and the REST listing endpoint returns IDs without them.
    fn address(&self) -> Result<Address, Error> {
        let name = self.state.id().name().ok_or(Error::UnnamedObject)?;
        Address::parse(&name)
    }
}

/// Errors that can occur while handling a request, each carrying the HTTP status it should
/// be reported as.
#[derive(Debug, thiserror::Error)]
enum Error {
    #[error("not found")]
    NotFound,
    #[error("address must be hex encoded")]
    InvalidAddress(#[from] hex::FromHexError),
    #[error("address must be 20 bytes: {found} hex digits provided")]
    InvalidAddressLength {
        found: usize,
    },
    #[error("amount must be a base-10 u128")]
    InvalidAmount(#[source] std::num::ParseIntError),
    #[error("balance overflow")]
    BalanceOverflow,
    #[error("balance blob was not 16 bytes")]
    InvalidBalanceBlob,
    #[error("account row was malformed")]
    InvalidAccountRow,
    #[error("object was not addressed by name")]
    UnnamedObject,
    #[error(transparent)]
    Worker(#[from] worker::Error),
}

impl Error {
    fn status_code(&self) -> u16 {
        match self {
            Error::InvalidAddress(_)
            | Error::InvalidAddressLength { .. }
            | Error::InvalidAmount(_) => 400,
            Error::NotFound => 404,
            Error::BalanceOverflow
            | Error::InvalidBalanceBlob
            | Error::InvalidAccountRow
            | Error::UnnamedObject
            | Error::Worker(_) => 500,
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

#[derive(Serialize)]
struct AddressResponse {
    address: String,
}

/// This is the standard fetch handler for a Cloudflare Worker
#[event(fetch)]
async fn fetch(req: Request, env: Env, _ctx: Context) -> Result<Response> {
    match route(req, env).await {
        Ok(resp) => Ok(resp),
        Err(err) => err.into_response(),
    }
}

/// Forwards each request to the Durable Object belonging to the account named in its path.
///
/// The namespace hashes that name into an object ID and handles placement, so there is no routing
/// table to maintain and no explicit creation step: an account's object exists the first time it
/// is addressed and stores nothing — and so reports a balance of 0 — until it is written to.
async fn route(req: Request, env: Env) -> Result<Response, Error> {
    let path = req.path();
    let segments: Vec<&str> = path.trim_matches('/').split('/').collect();

    // Validate before the address becomes an object name, so that malformed input cannot spin up
    // an instance.
    let address = match segments.as_slice() {
        ["balance", address] | ["balance", address, "increment"] => Address::parse(address)?,
        _ => return Err(Error::NotFound),
    };

    let stub = env.durable_object("MY_DURABLE_OBJECT")?.get_by_name(&address.name())?;
    Ok(stub.fetch_with_request(req).await?)
}
