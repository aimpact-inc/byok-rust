//! Actions that change something elsewhere, after a person or a rule confirmed them.
//!
//! [`Actions::start`] commits the action before it carries it out, and the receipt after that.
//! Between the two nobody can know whether it happened: the answer can get lost, and so can this
//! process. Then the action is asked what it finds. **[`Action::run`] is never called twice for one
//! key**, whatever happens in between.

use super::{
    Connector, Credential, Definition, NotOffered, Registry, Unavailable, Unfit, object_schema,
    unfit,
};
use crate::http::secret::{content_hash, uuid_of};
use crate::http::{Environment, Failure};
use async_trait::async_trait;
use byok_kernel::{Digest, TenantId};
use byok_store::actions::{ActionChange, ActionStore, DueAction};
use byok_store::runs::RowChange;
use byok_store::{StoreError, Versioned};
use serde::{Deserialize, Serialize};
use std::fmt;
use std::future::poll_fn;
use std::pin::pin;
use std::sync::Arc;
use std::task::Poll;

const PAGE: u32 = 64;
/// Only looks at the same action race with each other, and the store has its receipt after one of
/// them.
const MAX_CONFLICTS: usize = 32;
/// How long one look may take.
const LOOK_MS: u64 = 30_000;
/// The pause after the first look that found nothing. Each one is twice as long as the one before.
const PAUSE_MS: u64 = 5_000;
const PAUSE_MAX_MS: u64 = 60 * 60_000;
/// What nobody could find out for this long stays unknown.
pub const GIVE_UP_MS: u64 = 24 * 60 * 60_000;

/// What an action is, for the model that proposes it and the person who confirms it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ActionDefinition {
    /// The description has to change when the action comes to mean something else, because an
    /// approval holds only for the same [`Offered::contract`].
    pub about: Definition,
    /// The connector whose account it works with.
    pub connector: Option<String>,
    /// The owner may allow it for good. False for what must be asked every time.
    pub repeatable: bool,
    /// How long it may run: 1 second to 15 minutes.
    pub limit_ms: u64,
}

/// One action that was confirmed.
#[derive(Clone, Copy, Debug)]
pub struct Call<'a> {
    pub tenant: &'a TenantId,
    /// No other action has this id, also not one of another tenant. An action that leaves it in the
    /// other system, as an idempotency key or as a mark, can find its work again.
    pub id: &'a str,
    /// The input as it was confirmed.
    pub input: &'a str,
    /// It is there when the action has a connector.
    pub credential: Option<&'a Credential>,
}

/// What is known about a call. Whoever is not sure says `Unknown`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Outcome {
    /// It happened. The receipt says what came of it, for example the id of a document.
    Done { receipt: String },
    /// It did not happen, and what was sent for it cannot make it happen later.
    NotDone { why: String },
    /// `why` is for the log.
    Unknown { why: String },
}

#[async_trait]
pub trait Action: Send + Sync {
    /// Asked once, when the action is registered.
    fn definition(&self) -> ActionDefinition;

    /// Whether the action could take this input. It is asked before anybody has to confirm it, and
    /// the text of a refusal is for the model.
    fn check(&self, input: &str) -> Result<(), String>;

    /// Carries the action out. It is called once at most. After [`ActionDefinition::limit_ms`] it
    /// is dropped where it is.
    async fn run(&self, call: Call<'_>) -> Outcome;

    /// Finds out what became of [`Action::run`] and changes nothing. It is called when nobody runs
    /// the call any more. A request that `run` sent may still arrive then, so that finding nothing
    /// is `Unknown`, unless the other system rules a late arrival out.
    async fn find(&self, call: Call<'_>) -> Outcome;
}

/// An action as the Host offers it now.
pub struct Offered {
    action: Box<dyn Action>,
    connector: Option<Arc<dyn Connector>>,
    definition: ActionDefinition,
    contract: Digest,
}

impl fmt::Debug for Offered {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Offered")
            .field("definition", &self.definition)
            .field("contract", &self.contract)
            .finish_non_exhaustive()
    }
}

impl Offered {
    pub(super) fn new(
        action: Box<dyn Action>,
        definition: ActionDefinition,
        connector: Option<Arc<dyn Connector>>,
    ) -> Result<Self, Unfit> {
        let about = &definition.about;
        if about.name.is_empty() {
            return Err(unfit("", "an action needs a name"));
        }
        if object_schema(&about.input_schema).is_none() {
            return Err(unfit(
                &about.name,
                "its input schema is not one of an object",
            ));
        }
        if !(1_000..=15 * 60_000).contains(&definition.limit_ms) {
            return Err(unfit(&about.name, "it runs for 1 second to 15 minutes"));
        }
        let parts = [&about.name, &about.description, &about.input_schema];
        let parts = serde_json::to_string(&parts).map_err(|_| unfit(&about.name, "no JSON"))?;
        let contract = Digest::new(content_hash(&parts)).expect("a digest is not empty");
        Ok(Self {
            action,
            connector,
            definition,
            contract,
        })
    }

    pub fn definition(&self) -> &ActionDefinition {
        &self.definition
    }

    /// Digest of the name, the description and the schema. An approval names it.
    pub fn contract(&self) -> &Digest {
        &self.contract
    }

    /// See [`Action::check`].
    pub fn check(&self, input: &str) -> Result<(), String> {
        self.action.check(input)
    }

    /// What a call works with: nothing, a credential, or an error when it needs one and has none.
    async fn credential(
        &self,
        tenant: &TenantId,
        connection: Option<&str>,
    ) -> Result<Option<Credential>, StartError> {
        let Some(connector) = &self.connector else {
            return Ok(None);
        };
        let connection = connection.ok_or(StartError::NotConnected)?;
        let credential = connector.credential(tenant, connection).await?;
        credential.map(Some).ok_or(StartError::NotConnected)
    }
}

/// An action that a person or a rule confirmed.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Request {
    /// The idempotency key: what was confirmed, for example the id of a card. The same key is the
    /// same action for ever.
    pub key: String,
    pub action: String,
    /// The [`Offered::contract`] that was confirmed.
    pub contract: Digest,
    /// Byte for byte as it was confirmed.
    pub input: String,
    /// The connection to the account that was confirmed, when the action has a connector.
    pub connection: Option<String>,
}

/// How an action ended. It is written once.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "ending", rename_all = "snake_case")]
pub enum Ending {
    Done {
        receipt: String,
    },
    NotDone {
        why: String,
    },
    /// Nobody could find out within [`GIVE_UP_MS`]. It may have happened.
    Unknown,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Progress {
    /// It may have happened. [`Actions::advance`] finds out.
    Open,
    Ended(Ending),
}

#[derive(Debug, thiserror::Error)]
pub enum StartError {
    #[error(transparent)]
    NotOffered(#[from] NotOffered),
    #[error("the action means something else than what was confirmed")]
    ContractChanged,
    #[error("the tenant has no such connection now")]
    NotConnected,
    #[error(transparent)]
    Unavailable(#[from] Unavailable),
    #[error("the key is already used for a different action")]
    KeyReused,
    #[error(transparent)]
    Store(#[from] StoreError),
}

/// Whoever asks for actions, such as the cards of a Bot.
#[async_trait]
pub trait Asker: Send + Sync {
    /// The rows that change when an action ends. They are written in one commit with its receipt.
    /// A lost race calls it again, so it reads its rows inside of this call. An end cannot be
    /// refused: when it comes too late for the asker, no row changes.
    async fn ended(
        &self,
        tenant: &TenantId,
        request: &Request,
        ending: &Ending,
    ) -> Result<Vec<RowChange>, StoreError>;
}

/// Nobody has rows of its own.
#[derive(Clone, Copy, Debug)]
pub struct Nobody;

#[async_trait]
impl Asker for Nobody {
    async fn ended(
        &self,
        _: &TenantId,
        _: &Request,
        _: &Ending,
    ) -> Result<Vec<RowChange>, StoreError> {
        Ok(Vec::new())
    }
}

/// What the store keeps of an action.
#[derive(Clone, Serialize, Deserialize)]
struct Record {
    request: Request,
    begun: u64,
    state: State,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
enum State {
    /// Until the wake of the first look somebody may still carry it out.
    Open {
        looks: u32,
        wake: u64,
    },
    Ended {
        ending: Ending,
    },
}

impl Record {
    /// The state after `outcome` was learned, or the end that the action has already.
    fn learn(&self, outcome: &Outcome, now: u64) -> Result<State, Ending> {
        let looks = match &self.state {
            State::Open { looks, .. } => *looks,
            State::Ended { ending } => return Err(ending.clone()),
        };
        let ending = match outcome {
            Outcome::Done { receipt } => Ending::Done {
                receipt: receipt.clone(),
            },
            Outcome::NotDone { why } => Ending::NotDone { why: why.clone() },
            Outcome::Unknown { .. } if now >= self.begun.saturating_add(GIVE_UP_MS) => {
                Ending::Unknown
            }
            Outcome::Unknown { .. } => {
                let pause = PAUSE_MS << looks.min(10);
                return Ok(State::Open {
                    looks: looks.saturating_add(1),
                    wake: now.saturating_add(pause.min(PAUSE_MAX_MS)),
                });
            }
        };
        Ok(State::Ended { ending })
    }

    fn change(&self, expected: Option<u64>, rows: Vec<RowChange>) -> Result<ActionChange, Failure> {
        Ok(ActionChange {
            key: self.request.key.clone(),
            expected,
            body: serde_json::to_string(self)?,
            wake: match self.state {
                State::Open { wake, .. } => Some(wake),
                State::Ended { .. } => None,
            },
            rows,
        })
    }

    fn progress(self) -> Progress {
        match self.state {
            State::Open { .. } => Progress::Open,
            State::Ended { ending } => Progress::Ended(ending),
        }
    }
}

/// Carries actions out and keeps their receipts. The timer that calls [`Actions::advance`] belongs
/// to the caller, as the one of [`Runs`](crate::runs::Runs) does.
#[derive(Clone)]
pub struct Actions {
    pub registry: Arc<Registry>,
    pub store: Arc<dyn ActionStore>,
    pub environment: Arc<dyn Environment>,
    pub asker: Arc<dyn Asker>,
}

impl fmt::Debug for Actions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Actions")
            .field("registry", &self.registry)
            .finish_non_exhaustive()
    }
}

impl Actions {
    /// Carries a confirmed action out, and returns when its end is known or the action has run out
    /// of time. `rows` are those of the asker that say that it started, written in the same commit
    /// as the action. [`StoreError::Conflict`] means that one of them changed and nothing was
    /// sent, so the asker decides again.
    ///
    /// Repeating the call is safe at any time: it tells what is known and sends nothing. Dropping
    /// it is safe as well, and [`Actions::advance`] then finds out how the action ended.
    pub async fn start(
        &self,
        tenant: &TenantId,
        request: Request,
        rows: Vec<RowChange>,
    ) -> Result<Progress, StartError> {
        if let Some(progress) = self.repeated(tenant, &request).await? {
            return Ok(progress);
        }
        let offered = self.registry.action(&request.action)?;
        if offered.contract != request.contract {
            return Err(StartError::ContractChanged);
        }
        let connection = request.connection.as_deref();
        let credential = offered.credential(tenant, connection).await?;
        let begun = self.environment.now();
        let until = begun.saturating_add(offered.definition.limit_ms);
        let state = State::Open {
            looks: 0,
            wake: until,
        };
        let record = Record {
            request,
            begun,
            state,
        };
        let change = record.change(None, rows).map_err(StoreError::Backend)?;
        match self.store.commit_action(tenant, change).await {
            Ok(()) => {}
            Err(StoreError::Conflict) => {
                let repeated = self.repeated(tenant, &record.request).await?;
                return repeated.ok_or_else(|| StoreError::Conflict.into());
            }
            Err(error) => return Err(error.into()),
        }
        // From here on only this call may run it, until the time is over.
        let id = id(tenant, &record.request);
        let run = offered.action.run(Call {
            tenant,
            id: &id,
            input: &record.request.input,
            credential: credential.as_ref(),
        });
        let mut outcome = self.within(until, credential.as_ref(), run).await;
        if let Outcome::Unknown { .. } = outcome {
            self.log(&record.request, &outcome);
            outcome = self.look(tenant, &record.request).await;
        }
        Ok(self.learn(tenant, &record.request, outcome).await?)
    }

    /// Looks what became of every action whose time has come, in all tenants. One that fails stops
    /// no other one, and stays due.
    pub async fn advance(&self) -> Result<Vec<(DueAction, StoreError)>, StoreError> {
        let now = self.environment.now();
        let mut failed = Vec::new();
        let mut last = None;
        loop {
            let page = self.store.due_actions(now, last.as_ref(), PAGE).await?;
            for due in &page {
                if let Err(error) = self.settle(&due.tenant, &due.key).await {
                    failed.push((due.clone(), error));
                }
            }
            last = page.into_iter().last();
            if last.is_none() {
                return Ok(failed);
            }
        }
    }

    /// The first time at which [`Actions::advance`] has something to do. It can lie in the past.
    pub async fn next_wake(&self) -> Result<Option<u64>, StoreError> {
        self.store.next_action().await
    }

    async fn settle(&self, tenant: &TenantId, key: &str) -> Result<(), StoreError> {
        let found = self.load(tenant, key).await?;
        let Record { request, state, .. } = found.ok_or(StoreError::Conflict)?.value;
        if let State::Open { .. } = state {
            let outcome = self.look(tenant, &request).await;
            self.learn(tenant, &request, outcome).await?;
        }
        Ok(())
    }

    async fn look(&self, tenant: &TenantId, request: &Request) -> Outcome {
        let outcome = self.find(tenant, request).await;
        let outcome = outcome.unwrap_or_else(|error| Outcome::Unknown {
            why: error.to_string(),
        });
        self.log(request, &outcome);
        outcome
    }

    async fn find(&self, tenant: &TenantId, request: &Request) -> Result<Outcome, StartError> {
        let offered = self.registry.action(&request.action)?;
        let connection = request.connection.as_deref();
        let credential = offered.credential(tenant, connection).await?;
        let id = id(tenant, request);
        let find = offered.action.find(Call {
            tenant,
            id: &id,
            input: &request.input,
            credential: credential.as_ref(),
        });
        let until = self.environment.now().saturating_add(LOOK_MS);
        Ok(self.within(until, credential.as_ref(), find).await)
    }

    async fn learn(
        &self,
        tenant: &TenantId,
        request: &Request,
        outcome: Outcome,
    ) -> Result<Progress, StoreError> {
        for _ in 0..MAX_CONFLICTS {
            let found = self.load(tenant, &request.key).await?;
            let Versioned { revision, value } = found.ok_or(StoreError::Conflict)?;
            let state = match value.learn(&outcome, self.environment.now()) {
                Ok(state) => state,
                Err(ending) => return Ok(Progress::Ended(ending)),
            };
            let rows = match &state {
                State::Ended { ending } => self.asker.ended(tenant, request, ending).await?,
                State::Open { .. } => Vec::new(),
            };
            let next = Record { state, ..value };
            let change = next.change(Some(revision), rows);
            let change = change.map_err(StoreError::Backend)?;
            match self.store.commit_action(tenant, change).await {
                Ok(()) => return Ok(next.progress()),
                Err(StoreError::Conflict) => {}
                Err(error) => return Err(error),
            }
        }
        Err(StoreError::Conflict)
    }

    /// What is known about a request that was started before.
    async fn repeated(
        &self,
        tenant: &TenantId,
        request: &Request,
    ) -> Result<Option<Progress>, StartError> {
        match self.load(tenant, &request.key).await? {
            Some(found) if found.value.request != *request => Err(StartError::KeyReused),
            found => Ok(found.map(|found| found.value.progress())),
        }
    }

    async fn load(
        &self,
        tenant: &TenantId,
        key: &str,
    ) -> Result<Option<Versioned<Record>>, StoreError> {
        let found = self.store.load_action(tenant, key).await?;
        let Some(Versioned { revision, value }) = found else {
            return Ok(None);
        };
        let value = serde_json::from_str(&value);
        let value = value.map_err(|error| StoreError::Backend(error.into()))?;
        Ok(Some(Versioned { revision, value }))
    }

    /// Drops the work when its time is over. What it says goes on without the credential.
    async fn within(
        &self,
        until: u64,
        credential: Option<&Credential>,
        work: impl Future<Output = Outcome>,
    ) -> Outcome {
        let left = || until.saturating_sub(self.environment.now());
        let mut work = pin!(work);
        let mut sleep = self.environment.sleep(left());
        let outcome = poll_fn(|context| {
            loop {
                // The clock comes first. A computer that slept can wake up after the time is over,
                // and then the work must not go on: somebody may have looked for it already.
                if left() == 0 {
                    let why = "it ran out of time".into();
                    return Poll::Ready(Outcome::Unknown { why });
                }
                if let Poll::Ready(outcome) = work.as_mut().poll(context) {
                    return Poll::Ready(outcome);
                }
                if sleep.as_mut().poll(context).is_pending() {
                    return Poll::Pending;
                }
                sleep = self.environment.sleep(left());
            }
        })
        .await;
        match credential {
            Some(credential) => credential.hide_outcome(outcome),
            None => outcome,
        }
    }

    fn log(&self, request: &Request, outcome: &Outcome) {
        if let Outcome::Unknown { why } = outcome {
            let name = &request.action;
            let failure = format!("nobody knows yet how an action {name:?} ended: {why}");
            self.environment.failed(&failure.into());
        }
    }
}

fn id(tenant: &TenantId, request: &Request) -> String {
    uuid_of(&["byok-action-v1", tenant.as_str(), &request.key])
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every state with every outcome, on both sides of the time at which nobody looks any more.
    #[test]
    fn an_end_is_written_once_and_an_open_action_always_wakes_again() {
        const BEGUN: u64 = 1_000;
        let text = |text: &str| text.to_owned();
        let endings = [
            Ending::Done { receipt: text("r") },
            Ending::NotDone { why: text("n") },
            Ending::Unknown,
        ];
        let outcomes = [
            Outcome::Done { receipt: text("r") },
            Outcome::NotDone { why: text("n") },
            Outcome::Unknown { why: text("u") },
        ];
        let looks = [0, 1, 9, 10, 11, u32::MAX];
        let open = looks.map(|looks| State::Open { looks, wake: 0 });
        let ended = endings.clone().map(|ending| State::Ended { ending });
        for state in open.into_iter().chain(ended) {
            let record = Record {
                request: Request {
                    key: text("k"),
                    action: text("a"),
                    contract: Digest::new("c").unwrap(),
                    input: text("{}"),
                    connection: None,
                },
                begun: BEGUN,
                state,
            };
            for (outcome, ending) in outcomes.iter().zip(&endings) {
                for (now, is_over) in [
                    (BEGUN, false),
                    (BEGUN + GIVE_UP_MS - 1, false),
                    (BEGUN + GIVE_UP_MS, true),
                    (u64::MAX, true),
                ] {
                    let next = record.learn(outcome, now);
                    let looks = match &record.state {
                        State::Ended { ending } => {
                            assert_eq!(next.err().as_ref(), Some(ending));
                            continue;
                        }
                        State::Open { looks, .. } => *looks,
                    };
                    let is_known = !matches!(outcome, Outcome::Unknown { .. });
                    match next.unwrap_or_else(|_| panic!("it had not ended")) {
                        State::Ended { ending: found } => {
                            assert!(is_known || is_over);
                            assert_eq!(found, *ending);
                        }
                        State::Open { looks: next, wake } => {
                            assert!(!is_known && !is_over);
                            assert_eq!(next, looks.saturating_add(1));
                            let pause = wake - now;
                            assert!((PAUSE_MS..=PAUSE_MAX_MS).contains(&pause));
                            assert_eq!(pause == PAUSE_MAX_MS, looks > 9);
                        }
                    }
                }
            }
        }
    }
}
