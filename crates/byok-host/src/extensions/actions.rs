//! Actions that change something elsewhere, after a person or a rule confirmed them.
//!
//! [`Actions::start`] commits the action before it carries it out, and the receipt after that.
//! Between the two nobody can know whether it happened: the answer can get lost, and so can this
//! process. Then the action is asked what it finds. **[`Action::run`] is never called twice for one
//! key**, whatever happens in between.

use super::{
    Connector, Credential, Definition, NeedlessConnection, NotOffered, Registry, Unavailable,
    Unfit, object_schema, unfit,
};
use crate::http::secret::{content_hash, uuid_of};
use crate::http::{Environment, Failure};
use async_trait::async_trait;
use byok_kernel::{Digest, TenantId};
use byok_store::actions::{ActionChange, ActionStore, DueAction};
use byok_store::runs::{RowChange, RowCheck};
use byok_store::{StoreError, Versioned};
use serde::{Deserialize, Serialize};
use std::fmt;
use std::future::poll_fn;
use std::pin::{Pin, pin};
use std::sync::Arc;
use std::task::Poll;

const PAGE: u32 = 64;
/// Only looks at the same action race with each other, and the store has its receipt after one of
/// them.
const MAX_CONFLICTS: usize = 32;
/// How long one look may take, or the wait for a credential.
const LOOK_MS: u64 = 30_000;
/// The pause after the first try that came to nothing. Each one is twice as long as the one before.
const PAUSE_MS: u64 = 5_000;
const PAUSE_MAX_MS: u64 = 60 * 60_000;
/// What nobody could find out for this long stays unknown.
pub const GIVE_UP_MS: u64 = 24 * 60 * 60_000;
/// A look that comes this much too late says that the Host was away.
const AWAY_MS: u64 = 10 * 60_000;
/// So many looks since the Host was away last come before it gives up. With their pauses they take
/// more than 40 minutes, because a computer that starts may have no network yet.
const MIN_LOOKS: u32 = 10;
/// So many looks are enough in any case, because a Host whose timer always comes late seems to be
/// away before each of them. One that is never late takes less than half as many.
const MAX_LOOKS: u32 = 100;
/// So much of the reason why an end was not known at once is kept.
const WHY_MAX_CHARS: usize = 1024;

/// The pause after so many tries.
fn pause(tries: u32) -> u64 {
    (PAUSE_MS << tries.min(10)).min(PAUSE_MAX_MS)
}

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
    /// It happened. The receipt says what came of it, for example the id of a document. It is
    /// stored, and the asker may show it to a person and to the model.
    Done { receipt: String },
    /// It did not happen, and what was sent for it cannot make it happen later. `why` goes where a
    /// receipt goes, so it is no place for internals.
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
        let parts = serde_json::to_string(&(parts, &definition.connector))
            .map_err(|_| unfit(&about.name, "no JSON"))?;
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

    /// Digest of the name, the description, the schema and the connector. An approval names it.
    pub fn contract(&self) -> &Digest {
        &self.contract
    }

    /// See [`Action::check`].
    pub fn check(&self, input: &str) -> Result<(), String> {
        self.action.check(input)
    }

    /// What a call works with: nothing, a credential, or an error when the connection does not fit.
    async fn credential(
        &self,
        tenant: &TenantId,
        connection: Option<&str>,
    ) -> Result<Option<Credential>, StartError> {
        let (connector, connection) = match (&self.connector, connection) {
            (Some(connector), Some(connection)) => (connector, connection),
            (Some(_), None) => return Err(StartError::NotConnected),
            (None, Some(_)) => {
                let name = self.definition.about.name.clone();
                return Err(NeedlessConnection(name).into());
            }
            (None, None) => return Ok(None),
        };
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

/// How an action ended. It is written once. What it says may reach a person and the model.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "ending", rename_all = "snake_case")]
pub enum Ending {
    Done {
        receipt: String,
    },
    NotDone {
        why: String,
    },
    /// Nobody could find out within [`GIVE_UP_MS`], or longer if the Host was away. It may have
    /// happened.
    Unknown,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Progress {
    /// It may have happened. [`Actions::advance`] finds out.
    Open,
    /// This is final. The asker can hear of it a little later, see [`Asker::ended`].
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
    #[error(transparent)]
    NeedlessConnection(#[from] NeedlessConnection),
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
    /// refused: when it comes too late for the asker, no row changes. After an error the Host keeps
    /// the end and asks again later.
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

/// Why an end was not known at once.
enum Unclear {
    /// By the one who carried it out.
    Told(String),
    /// Whoever looked for the action. The other one can still tell.
    NobodyTold,
}

/// What the store keeps of an action.
#[derive(Clone, Serialize, Deserialize)]
struct Record {
    request: Request,
    begun: u64,
    /// Why its end was not known at once, for whoever looks into a problem. No person or model
    /// reads it otherwise.
    unclear: Option<String>,
    state: State,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
enum State {
    /// Until the wake of the first look somebody may still carry it out.
    Open {
        /// Since the Host was away last.
        looks: u32,
        all_looks: u32,
        wake: u64,
    },
    /// The end is known, and the asker could not take it yet.
    Known {
        ending: Ending,
        tries: u32,
        wake: u64,
    },
    Ended {
        ending: Ending,
    },
}

impl Record {
    /// The state after `outcome` was learned. Only an open action learns something.
    fn learn(&self, outcome: &Outcome, now: u64) -> State {
        let State::Open {
            looks,
            all_looks,
            wake,
        } = self.state
        else {
            return self.state.clone();
        };
        let is_back = now > wake.saturating_add(AWAY_MS);
        let looks = if is_back { 1 } else { looks.saturating_add(1) };
        let all_looks = all_looks.saturating_add(1);
        let is_enough = looks >= MIN_LOOKS || all_looks >= MAX_LOOKS;
        let is_over = now >= self.begun.saturating_add(GIVE_UP_MS) && is_enough;
        let ending = match outcome {
            Outcome::Done { receipt } => Ending::Done {
                receipt: receipt.clone(),
            },
            Outcome::NotDone { why } => Ending::NotDone { why: why.clone() },
            Outcome::Unknown { .. } if is_over => Ending::Unknown,
            Outcome::Unknown { .. } => {
                let wake = now.saturating_add(pause(looks - 1));
                return State::Open {
                    looks,
                    all_looks,
                    wake,
                };
            }
        };
        let (tries, wake) = (0, now);
        State::Known {
            ending,
            tries,
            wake,
        }
    }

    fn change(&self, expected: Option<u64>, rows: Vec<RowChange>) -> Result<ActionChange, Failure> {
        Ok(ActionChange {
            key: self.request.key.clone(),
            expected,
            body: serde_json::to_string(self)?,
            wake: match self.state {
                State::Open { wake, .. } | State::Known { wake, .. } => Some(wake),
                State::Ended { .. } => None,
            },
            rows,
            checks: Vec::new(),
        })
    }

    fn progress(self) -> Progress {
        match self.state {
            State::Open { .. } => Progress::Open,
            State::Known { ending, .. } | State::Ended { ending } => Progress::Ended(ending),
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
    /// as the action.
    /// `checks` are the ones that it only read, such as the rule that allowed the action. If one of
    /// them changed before that commit, nothing starts. A later change stops nothing.
    ///
    /// After a [`StoreError`] the action can have started or not. [`StoreError::Conflict`] mostly
    /// means that one of these rows changed and nothing was sent, but it can also come after the
    /// action ran. The asker reads its rows again: if they say that it started, it did.
    ///
    /// Repeating the call is safe at any time: it tells what is known and sends nothing. Dropping
    /// it is safe as well, and [`Actions::advance`] then finds out how the action ended.
    pub async fn start(
        &self,
        tenant: &TenantId,
        request: Request,
        rows: Vec<RowChange>,
        checks: Vec<RowCheck>,
    ) -> Result<Progress, StartError> {
        if let Some(progress) = self.repeated(tenant, &request).await? {
            return Ok(progress);
        }
        let offered = self.registry.action(&request.action)?;
        if offered.contract != request.contract {
            return Err(StartError::ContractChanged);
        }
        let credential = self.credential(tenant, offered, &request).await;
        let credential = match credential {
            Ok(credential) => credential,
            // Another call with this key can have begun in the meantime.
            Err(error) => {
                let repeated = self.repeated(tenant, &request).await?;
                return repeated.ok_or(error);
            }
        };
        let begun = self.environment.now();
        let until = begun.saturating_add(offered.definition.limit_ms);
        let state = State::Open {
            looks: 0,
            all_looks: 0,
            wake: until,
        };
        let record = Record {
            request,
            begun,
            unclear: None,
            state,
        };
        let change = record.change(None, rows).map_err(StoreError::Backend)?;
        let change = ActionChange { checks, ..change };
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
        let outcome = self.within(until, run).await;
        let mut outcome = hidden(credential.as_ref(), outcome);
        let mut unclear = None;
        if let Outcome::Unknown { why } = &outcome {
            unclear = Some(Unclear::Told(why.chars().take(WHY_MAX_CHARS).collect()));
            self.log(&record.request, &outcome);
            outcome = self.look(tenant, &record.request).await;
        }
        let request = &record.request;
        Ok(self.learn(tenant, request, &outcome, unclear).await?)
    }

    /// Looks what became of every action whose time has come, in all tenants. One that fails stops
    /// no other one, and stays due.
    pub async fn advance(&self) -> Result<Vec<(DueAction, StoreError)>, StoreError> {
        let now = self.environment.now();
        let mut failed = Vec::new();
        let mut last = None;
        loop {
            let page = self.store.due_actions(now, last.as_ref(), PAGE).await?;
            // Side by side, so that one system that does not answer holds nobody else up.
            let settling = page.iter().map(|due| self.settle(&due.tenant, &due.key));
            for (due, settled) in page.iter().zip(all(settling).await) {
                if let Err(error) = settled {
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
        let (outcome, unclear) = match state {
            State::Open { .. } => {
                let outcome = self.look(tenant, &request).await;
                (outcome, Some(Unclear::NobodyTold))
            }
            // Nobody has to look again, and nothing more is learned.
            State::Known { .. } => (Outcome::Unknown { why: String::new() }, None),
            State::Ended { .. } => return Ok(()),
        };
        let learned = self.learn(tenant, &request, &outcome, unclear);
        learned.await.map(drop)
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
        let credential = self.credential(tenant, offered, request).await?;
        let id = id(tenant, request);
        let find = offered.action.find(Call {
            tenant,
            id: &id,
            input: &request.input,
            credential: credential.as_ref(),
        });
        let until = self.environment.now().saturating_add(LOOK_MS);
        let outcome = self.within(until, find).await;
        Ok(hidden(credential.as_ref(), outcome))
    }

    async fn credential(
        &self,
        tenant: &TenantId,
        offered: &Offered,
        request: &Request,
    ) -> Result<Option<Credential>, StartError> {
        let until = self.environment.now().saturating_add(LOOK_MS);
        let credential = offered.credential(tenant, request.connection.as_deref());
        let credential = self.within(until, credential).await;
        credential.unwrap_or(Err(Unavailable.into()))
    }

    async fn learn(
        &self,
        tenant: &TenantId,
        request: &Request,
        outcome: &Outcome,
        unclear: Option<Unclear>,
    ) -> Result<Progress, StoreError> {
        for conflicts in 0..2 * MAX_CONFLICTS {
            let found = self.load(tenant, &request.key).await?;
            let Versioned { revision, value } = found.ok_or(StoreError::Conflict)?;
            let now = self.environment.now();
            let mut failure = None;
            let told = match &unclear {
                Some(Unclear::Told(why)) => Some(why),
                Some(Unclear::NobodyTold) | None => None,
            };
            let (state, rows) = match value.learn(outcome, now) {
                // A look at the same moment can end it before the one who knows why.
                State::Ended { ending } if told.is_none() || told == value.unclear.as_ref() => {
                    return Ok(Progress::Ended(ending));
                }
                state @ (State::Open { .. } | State::Ended { .. }) => (state, Vec::new()),
                State::Known { ending, tries, .. } => {
                    let rows = if conflicts < MAX_CONFLICTS {
                        self.asker.ended(tenant, request, &ending).await
                    } else {
                        Err(StoreError::Conflict)
                    };
                    match rows {
                        Ok(rows) => (State::Ended { ending }, rows),
                        // The end must not get lost with the rows of the asker.
                        Err(error) => {
                            failure = Some(error);
                            let wake = now.saturating_add(pause(tries));
                            let tries = tries.saturating_add(1);
                            let known = State::Known {
                                ending,
                                tries,
                                wake,
                            };
                            (known, Vec::new())
                        }
                    }
                }
            };
            let next = Record {
                unclear: told.cloned().or(value.unclear).or_else(|| {
                    let is_unclear = unclear.is_some();
                    is_unclear.then(|| "it was interrupted".into())
                }),
                state,
                ..value
            };
            let change = next.change(Some(revision), rows);
            let change = change.map_err(StoreError::Backend)?;
            match self.store.commit_action(tenant, change).await {
                Ok(()) => return failure.map_or(Ok(next.progress()), Err),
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

    /// Drops the work when its time is over.
    async fn within<T>(&self, until: u64, work: impl Future<Output = T>) -> Option<T> {
        let left = || until.saturating_sub(self.environment.now());
        let mut work = pin!(work);
        let mut sleep = self.environment.sleep(left());
        poll_fn(|context| {
            loop {
                // The clock comes first. A computer that slept can wake up after the time is over,
                // and then the work must not go on: somebody may have looked for it already.
                if left() == 0 {
                    return Poll::Ready(None);
                }
                if let Poll::Ready(done) = work.as_mut().poll(context) {
                    return Poll::Ready(Some(done));
                }
                if sleep.as_mut().poll(context).is_pending() {
                    return Poll::Pending;
                }
                sleep = self.environment.sleep(left());
            }
        })
        .await
    }

    fn log(&self, request: &Request, outcome: &Outcome) {
        if let Outcome::Unknown { why } = outcome {
            let name = &request.action;
            let failure = format!("nobody knows yet how an action {name:?} ended: {why}");
            self.environment.failed(&failure.into());
        }
    }
}

/// The outcome without the credential, or `None` when the time was over.
fn hidden(credential: Option<&Credential>, outcome: Option<Outcome>) -> Outcome {
    let outcome = outcome.unwrap_or_else(|| Outcome::Unknown {
        why: "it ran out of time".into(),
    });
    match credential {
        Some(credential) => credential.hide_outcome(outcome),
        None => outcome,
    }
}

/// Waits for all of them at once.
async fn all<T>(work: impl Iterator<Item = impl Future<Output = T>>) -> Vec<T> {
    enum Part<F, T> {
        Running(Pin<Box<F>>),
        Done(T),
    }
    let mut parts: Vec<_> = work.map(|work| Part::Running(Box::pin(work))).collect();
    poll_fn(|context| {
        let mut is_done = true;
        for part in &mut parts {
            if let Part::Running(work) = part {
                match work.as_mut().poll(context) {
                    Poll::Ready(done) => *part = Part::Done(done),
                    Poll::Pending => is_done = false,
                }
            }
        }
        if is_done {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    })
    .await;
    let done = parts.into_iter().filter_map(|part| match part {
        Part::Done(done) => Some(done),
        Part::Running(_) => None,
    });
    done.collect()
}

fn id(tenant: &TenantId, request: &Request) -> String {
    uuid_of(&["byok-action-v1", tenant.as_str(), &request.key])
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every state with every outcome, on both sides of the times at which the rules change.
    #[test]
    fn a_known_end_never_changes_and_an_open_action_always_wakes_again() {
        const BEGUN: u64 = 1_000;
        const OVER: u64 = BEGUN + GIVE_UP_MS;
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
        let record = |state| Record {
            request: Request {
                key: text("k"),
                action: text("a"),
                contract: Digest::new("c").unwrap(),
                input: text("{}"),
                connection: None,
            },
            begun: BEGUN,
            unclear: None,
            state,
        };
        let json = |state: &State| serde_json::to_string(state).unwrap();
        for ending in endings.clone() {
            let known = State::Known {
                ending: ending.clone(),
                tries: 3,
                wake: 5,
            };
            for state in [known, State::Ended { ending }] {
                for outcome in &outcomes {
                    for now in [BEGUN, OVER, u64::MAX] {
                        let next = record(state.clone()).learn(outcome, now);
                        assert_eq!(json(&next), json(&state));
                    }
                }
            }
        }
        for (looks, now, late) in [0, 1, 8, 9, 10, 11, 98, 99, u32::MAX]
            .into_iter()
            .flat_map(|looks| [BEGUN, OVER - 1, OVER, u64::MAX].map(|now| (looks, now)))
            .flat_map(|(looks, now)| [0, AWAY_MS, AWAY_MS + 1].map(|late| (looks, now, late)))
        {
            let wake = now.saturating_sub(late);
            let is_back = now - wake > AWAY_MS;
            let all_looks = looks;
            let open = record(State::Open {
                looks,
                all_looks,
                wake,
            });
            for (outcome, expected) in outcomes.iter().zip(&endings) {
                let is_known = !matches!(outcome, Outcome::Unknown { .. });
                let is_enough = if is_back {
                    all_looks >= MAX_LOOKS - 1
                } else {
                    looks >= MIN_LOOKS - 1
                };
                let is_over = now >= OVER && is_enough;
                match open.learn(outcome, now) {
                    State::Known { ending, tries, .. } => {
                        assert!(is_known || is_over);
                        assert_eq!((&ending, tries), (expected, 0));
                    }
                    State::Open {
                        looks: next,
                        all_looks: all,
                        wake,
                    } => {
                        assert!(!is_known && !is_over);
                        let before = if is_back { 0 } else { looks };
                        assert_eq!(next, before.saturating_add(1));
                        assert_eq!(all, all_looks.saturating_add(1));
                        assert!(wake > now || now == u64::MAX);
                        assert!(wake - now <= PAUSE_MAX_MS);
                    }
                    State::Ended { .. } => panic!("nobody told the asker"),
                }
            }
        }
        assert_eq!([0, 1, 9].map(pause), [5_000, 10_000, 2_560_000]);
        assert_eq!([10, u32::MAX].map(pause), [PAUSE_MAX_MS; 2]);
        // As long as `MIN_LOOKS` says.
        assert!((0..MIN_LOOKS - 1).map(pause).sum::<u64>() > 40 * 60_000);
    }
}
