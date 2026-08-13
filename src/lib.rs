use std::time::Duration;

use serde::{Deserialize, Serialize};
use worker::wasm_bindgen::JsValue;
use worker::*;

/// How many pending transfers one alarm run will attempt before rescheduling itself.
///
/// Each attempt is a sequential round trip to another object, so an unbounded loop here would risk
/// running into the Worker CPU limit on an account with a large backlog.
const SETTLE_BATCH: usize = 32;

/// Ceiling on the retry backoff exponent, capping the delay between settlement attempts at 64s.
const MAX_BACKOFF_EXPONENT: i64 = 6;

/// A 20-byte account address.
///
/// Its canonical lowercase hex encoding doubles as the Durable Object name, which is what lets
/// every account get its own object without a routing table.
#[derive(Clone, Copy, PartialEq, Eq)]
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

    /// Reads an address out of a 20-byte column.
    fn from_column(bytes: &[u8]) -> Result<Self, Error> {
        Ok(Self(bytes.try_into().map_err(|_| Error::InvalidAccountRow)?))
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

/// The persisted state of one account.
struct AccountRow {
    balance: u128,
    /// Counter for outbound transfers. Paired with the sender's address it forms a transfer
    /// identifier that is unique for all time, which is what makes the credit side idempotent.
    nonce: i64,
}

/// A debit that has been taken from the sender but not yet credited to the payee.
struct Pending {
    nonce: i64,
    payee: Address,
    amount: u128,
    attempts: i64,
}

/// A single account's balance. One Durable Object per address.
#[durable_object]
pub struct MyDurableObject {
    state: State,
    env: Env,
}

impl DurableObject for MyDurableObject {
    /// Runs every time the object is brought into memory — on first use and again after each
    /// eviction — not once per account. `sql().exec()` is synchronous, so no request can observe a
    /// half-built schema.
    fn new(state: State, env: Env) -> Self {
        let sql = state.storage().sql();

        sql.exec(
            "CREATE TABLE IF NOT EXISTS account (
				id INTEGER PRIMARY KEY CHECK (id = 0),
				address BLOB(20) NOT NULL,
				balance BLOB(16) NOT NULL,
				nonce INTEGER NOT NULL DEFAULT 0
			);",
            None,
        )
        .expect("failed to create account table");

        // Transfers this account has been debited for but which the payee has not yet acknowledged.
        // A row is removed only once its credit is confirmed, so this doubles as the retry queue.
        sql.exec(
            "CREATE TABLE IF NOT EXISTS outbound (
				nonce INTEGER PRIMARY KEY,
				payee BLOB(20) NOT NULL,
				amount BLOB(16) NOT NULL,
				attempts INTEGER NOT NULL DEFAULT 0
			);",
            None,
        )
        .expect("failed to create outbound table");

        // Credits already applied to this account. The sender retries until it gets an
        // acknowledgement, so the same credit can arrive more than once; this is what stops the
        // second delivery from paying out twice.
        sql.exec(
            "CREATE TABLE IF NOT EXISTS inbound (
				payer BLOB(20) NOT NULL,
				nonce INTEGER NOT NULL,
				PRIMARY KEY (payer, nonce)
			);",
            None,
        )
        .expect("failed to create inbound table");

        Self { state, env }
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

    /// Drives the credit half of this account's outstanding transfers.
    async fn alarm(&self) -> Result<Response> {
        match self.settle().await {
            Ok(settled) => Response::from_json(&SettleResponse { settled }),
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

            (Method::Post, ["balance", _, "transfer"]) => {
                let body: TransferRequest = req.json().await?;
                let payee = Address::parse(&body.to)?;
                let amount: u128 = body.amount.parse().map_err(Error::InvalidAmount)?;
                Ok(Response::from_json(&self.transfer(payee, amount).await?)?)
            }

            (Method::Get, ["balance", _, "transfers"]) => {
                let pending = self.pending(usize::MAX)?;
                // Re-arm in case an alarm was lost between the debit committing and the alarm
                // being scheduled. Settlement is otherwise entirely alarm-driven.
                if !pending.is_empty() && self.state.storage().get_alarm().await?.is_none() {
                    self.state.storage().set_alarm(Duration::ZERO).await?;
                }
                Ok(Response::from_json(&PendingResponse {
                    pending: pending.iter().map(PendingResponseItem::new).collect(),
                })?)
            }

            // Applied by a paying account's alarm handler. Deliberately not routed by the Worker:
            // reaching this from the outside would be a mint.
            (Method::Post, ["credit"]) => {
                let body: CreditRequest = req.json().await?;
                let payer = Address::parse(&body.payer)?;
                let nonce: i64 = body.nonce.parse().map_err(Error::InvalidNonce)?;
                let amount: u128 = body.amount.parse().map_err(Error::InvalidAmount)?;
                let balance = self.credit(payer, nonce, amount)?;
                Ok(Response::from_json(&BalanceResponse { balance: balance.to_string() })?)
            }

            // Answers "which account is this object?" for a stub opened from a bare object ID.
            (Method::Get, ["address"]) => {
                let address = self.address()?;
                Ok(Response::from_json(&AddressResponse { address: address.name() })?)
            }

            _ => Err(Error::NotFound),
        }
    }

    /// Debits this account and queues the matching credit to `payee`.
    ///
    /// The debit is durable before this returns; the credit is not. Settlement is left to the
    /// alarm handler, so a payee that is slow, overloaded, or mid-eviction cannot hold up the
    /// caller — the two halves are never applied under one lock.
    async fn transfer(&self, payee: Address, amount: u128) -> Result<TransferResponse, Error> {
        let payer = self.address()?;

        // The payee's credit arrives as a request to its object. Were that this same object, the
        // alarm handler would be waiting on an input gate it is itself holding.
        if payee == payer {
            return Err(Error::SelfTransfer);
        }

        let account = self.row()?;
        let balance = account
            .as_ref()
            .map(|a| a.balance)
            .unwrap_or(0)
            .checked_sub(amount)
            .ok_or(Error::InsufficientBalance)?;
        let nonce = account.map(|a| a.nonce).unwrap_or(0);

        // No await separates these two writes, so they land in the same storage transaction: the
        // debit can never be durable without the record of what it was for.
        let sql = self.state.storage().sql();
        sql.exec(
            "INSERT INTO account (id, address, balance, nonce) VALUES (0, ?, ?, ?)
			ON CONFLICT(id) DO UPDATE SET balance = excluded.balance, nonce = excluded.nonce",
            vec![
                SqlStorageValue::Blob(payer.0.to_vec()),
                SqlStorageValue::Blob(balance.to_be_bytes().to_vec()),
                SqlStorageValue::Integer(nonce + 1),
            ],
        )?;
        sql.exec(
            "INSERT INTO outbound (nonce, payee, amount) VALUES (?, ?, ?)",
            vec![
                SqlStorageValue::Integer(nonce),
                SqlStorageValue::Blob(payee.0.to_vec()),
                SqlStorageValue::Blob(amount.to_be_bytes().to_vec()),
            ],
        )?;

        self.state.storage().set_alarm(Duration::ZERO).await?;

        Ok(TransferResponse {
            nonce: nonce.to_string(),
            to: payee.name(),
            amount: amount.to_string(),
            balance: balance.to_string(),
        })
    }

    /// Attempts to deliver each outstanding credit, clearing the ones that are acknowledged and
    /// rescheduling itself for the ones that are not.
    async fn settle(&self) -> Result<usize, Error> {
        let payer = self.address()?;
        let pending = self.pending(SETTLE_BATCH)?;
        let batch_was_full = pending.len() == SETTLE_BATCH;

        let mut settled = 0;
        let mut retry_after: Option<i64> = None;

        for transfer in pending {
            match self.deliver(payer, &transfer).await {
                Ok(()) => {
                    self.state.storage().sql().exec(
                        "DELETE FROM outbound WHERE nonce = ?",
                        vec![SqlStorageValue::Integer(transfer.nonce)],
                    )?;
                    settled += 1;
                }
                Err(_) => {
                    self.state.storage().sql().exec(
                        "UPDATE outbound SET attempts = attempts + 1 WHERE nonce = ?",
                        vec![SqlStorageValue::Integer(transfer.nonce)],
                    )?;
                    // Back off on the slowest of the failures rather than the last one seen.
                    retry_after = Some(retry_after.unwrap_or(0).max(transfer.attempts + 1));
                }
            }
        }

        // A full batch may have left more behind it; come straight back for those.
        let delay = match (retry_after, batch_was_full) {
            (Some(attempts), _) => Some(backoff(attempts)),
            (None, true) => Some(Duration::ZERO),
            (None, false) => None,
        };
        if let Some(delay) = delay {
            self.state.storage().set_alarm(delay).await?;
        }

        Ok(settled)
    }

    /// Hands one credit to the payee's object, returning an error unless it acknowledges.
    async fn deliver(&self, payer: Address, transfer: &Pending) -> Result<(), Error> {
        let body = serde_json::to_string(&CreditRequest {
            payer: payer.name(),
            nonce: transfer.nonce.to_string(),
            amount: transfer.amount.to_string(),
        })?;

        let mut init = RequestInit::new();
        init.with_method(Method::Post).with_body(Some(JsValue::from_str(&body)));
        let req = Request::new_with_init("http://account/credit", &init)?;

        let stub = self.env.durable_object("MY_DURABLE_OBJECT")?.get_by_name(&transfer.payee.name())?;
        let resp = stub.fetch_with_request(req).await?;

        match resp.status_code() {
            200 => Ok(()),
            status => Err(Error::CreditRejected { status }),
        }
    }

    /// Applies a credit from `payer`, ignoring one that has already been applied.
    ///
    /// Returning the balance unchanged on a repeat is what lets the payer retry freely: it cannot
    /// tell a lost response from a lost request, so it has to be safe to send both.
    fn credit(&self, payer: Address, nonce: i64, amount: u128) -> Result<u128, Error> {
        let payee = self.address()?;

        if self.credit_applied(payer, nonce)? {
            return self.balance();
        }

        let balance = self.balance()?.checked_add(amount).ok_or(Error::BalanceOverflow)?;

        // Again no await between the two: the credit and the record of having applied it commit
        // together, or neither does.
        let sql = self.state.storage().sql();
        sql.exec(
            "INSERT INTO inbound (payer, nonce) VALUES (?, ?)",
            vec![
                SqlStorageValue::Blob(payer.0.to_vec()),
                SqlStorageValue::Integer(nonce),
            ],
        )?;
        sql.exec(
            "INSERT INTO account (id, address, balance) VALUES (0, ?, ?)
			ON CONFLICT(id) DO UPDATE SET balance = excluded.balance",
            vec![
                SqlStorageValue::Blob(payee.0.to_vec()),
                SqlStorageValue::Blob(balance.to_be_bytes().to_vec()),
            ],
        )?;

        Ok(balance)
    }

    /// Whether this exact transfer has already been credited.
    fn credit_applied(&self, payer: Address, nonce: i64) -> Result<bool, Error> {
        let mut rows = self
            .state
            .storage()
            .sql()
            .exec(
                "SELECT 1 FROM inbound WHERE payer = ? AND nonce = ?",
                vec![
                    SqlStorageValue::Blob(payer.0.to_vec()),
                    SqlStorageValue::Integer(nonce),
                ],
            )?
            .raw();

        Ok(rows.next().is_some())
    }

    /// This account's balance, or 0 if it has never been written to.
    fn balance(&self) -> Result<u128, Error> {
        Ok(self.row()?.map(|a| a.balance).unwrap_or(0))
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
    fn row(&self) -> Result<Option<AccountRow>, Error> {
        let mut rows = self
            .state
            .storage()
            .sql()
            .exec("SELECT balance, nonce FROM account WHERE id = 0", None)?
            .raw();

        let Some(row) = rows.next() else {
            return Ok(None);
        };
        let row = row?;

        let (Some(SqlStorageValue::Blob(balance)), Some(SqlStorageValue::Integer(nonce))) =
            (row.first(), row.get(1))
        else {
            return Err(Error::InvalidAccountRow);
        };

        Ok(Some(AccountRow {
            balance: decode_balance(balance)?,
            nonce: *nonce,
        }))
    }

    /// The oldest outstanding transfers, in the order they were made.
    fn pending(&self, limit: usize) -> Result<Vec<Pending>, Error> {
        let rows = self
            .state
            .storage()
            .sql()
            .exec(
                "SELECT nonce, payee, amount, attempts FROM outbound ORDER BY nonce LIMIT ?",
                vec![SqlStorageValue::Integer(limit.min(i64::MAX as usize) as i64)],
            )?
            .raw();

        rows.map(|row| {
            let row = row?;
            let (
                Some(SqlStorageValue::Integer(nonce)),
                Some(SqlStorageValue::Blob(payee)),
                Some(SqlStorageValue::Blob(amount)),
                Some(SqlStorageValue::Integer(attempts)),
            ) = (row.first(), row.get(1), row.get(2), row.get(3))
            else {
                return Err(Error::InvalidPendingRow);
            };

            Ok(Pending {
                nonce: *nonce,
                payee: Address::from_column(payee)?,
                amount: decode_balance(amount)?,
                attempts: *attempts,
            })
        })
        .collect()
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

/// Reads a `u128` out of a 16-byte big-endian column.
fn decode_balance(bytes: &[u8]) -> Result<u128, Error> {
    Ok(u128::from_be_bytes(bytes.try_into().map_err(|_| Error::InvalidBalanceBlob)?))
}

/// Delay before the next settlement attempt, doubling per failure up to a cap.
fn backoff(attempts: i64) -> Duration {
    Duration::from_secs(1 << attempts.clamp(0, MAX_BACKOFF_EXPONENT))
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
    #[error("nonce must be a base-10 i64")]
    InvalidNonce(#[source] std::num::ParseIntError),
    #[error("insufficient balance")]
    InsufficientBalance,
    #[error("an account cannot transfer to itself")]
    SelfTransfer,
    #[error("balance overflow")]
    BalanceOverflow,
    #[error("payee rejected the credit with status {status}")]
    CreditRejected {
        status: u16,
    },
    #[error("balance blob was not 16 bytes")]
    InvalidBalanceBlob,
    #[error("account row was malformed")]
    InvalidAccountRow,
    #[error("pending transfer row was malformed")]
    InvalidPendingRow,
    #[error("object was not addressed by name")]
    UnnamedObject,
    #[error("could not encode the credit request")]
    Encode(#[from] serde_json::Error),
    #[error(transparent)]
    Worker(#[from] worker::Error),
}

impl Error {
    fn status_code(&self) -> u16 {
        match self {
            Error::InvalidAddress(_)
            | Error::InvalidAddressLength { .. }
            | Error::InvalidAmount(_)
            | Error::InvalidNonce(_)
            | Error::InsufficientBalance
            | Error::SelfTransfer => 400,
            Error::NotFound => 404,
            Error::BalanceOverflow
            | Error::CreditRejected { .. }
            | Error::InvalidBalanceBlob
            | Error::InvalidAccountRow
            | Error::InvalidPendingRow
            | Error::UnnamedObject
            | Error::Encode(_)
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

#[derive(Deserialize)]
struct TransferRequest {
    to: String,
    amount: String,
}

#[derive(Serialize, Deserialize)]
struct CreditRequest {
    payer: String,
    nonce: String,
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

#[derive(Serialize)]
struct TransferResponse {
    nonce: String,
    to: String,
    amount: String,
    balance: String,
}

#[derive(Serialize)]
struct PendingResponse {
    pending: Vec<PendingResponseItem>,
}

#[derive(Serialize)]
struct PendingResponseItem {
    nonce: String,
    to: String,
    amount: String,
    attempts: String,
}

impl PendingResponseItem {
    fn new(pending: &Pending) -> Self {
        Self {
            nonce: pending.nonce.to_string(),
            to: pending.payee.name(),
            amount: pending.amount.to_string(),
            attempts: pending.attempts.to_string(),
        }
    }
}

#[derive(Serialize)]
struct SettleResponse {
    settled: usize,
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
///
/// This is an allowlist: routes the objects expose but that are not listed here, `credit` in
/// particular, stay unreachable from outside.
async fn route(req: Request, env: Env) -> Result<Response, Error> {
    let path = req.path();
    let segments: Vec<&str> = path.trim_matches('/').split('/').collect();

    // Validate before the address becomes an object name, so that malformed input cannot spin up
    // an instance.
    let address = match segments.as_slice() {
        ["balance", address]
        | ["balance", address, "increment"]
        | ["balance", address, "transfer"]
        | ["balance", address, "transfers"] => Address::parse(address)?,
        _ => return Err(Error::NotFound),
    };

    let stub = env.durable_object("MY_DURABLE_OBJECT")?.get_by_name(&address.name())?;
    Ok(stub.fetch_with_request(req).await?)
}
