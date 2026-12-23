//! Carries out the actions of approved cards.
//!
//! The rows of a card say that its action started in the same commit as the
//! [`Actions`](byok_host::extensions::Actions) do, and the
//! same holds for the end. So no crash leaves a card that knows less than the other side, and the id
//! of the card is the key that keeps the action from happening twice.

use super::ear::{Item, News};
use super::{Turns, backend, new_turn};
use crate::channel;
use crate::content::name;
use crate::rules::{ActionReport, Ask, Kind, Offer, Proposal, Refusal, Step};
use crate::store::{Act, Claim, Error, end_of_action};
use crate::{CardId, ClaimId, ThreadId};
use async_trait::async_trait;
use byok_host::extensions::{Asker, Ending, Offered, Request as ActionRequest, StartError};
use byok_host::http::Environment;
use byok_kernel::TenantId;
use byok_store::StoreError;
use byok_store::runs::{RowChange, RunStore};
use std::collections::btree_map::{BTreeMap, Entry};
use std::fmt;
use std::future::poll_fn;
use std::pin::pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Poll, Waker};

const MAX_CONFLICTS: usize = 32;
/// How long an action waits that cannot start, for example because its account is gone.
const PAUSE_MS: u64 = 10 * 60 * 1000;

/// A card whose action has to start. See [`Turns::act`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Approved {
    pub tenant: TenantId,
    pub card: CardId,
}

/// What an approval holds for.
pub(super) fn kind(offered: &Offered) -> Kind {
    Kind {
        action: offered.definition().about.name.clone(),
        contract: offered.contract().as_str().into(),
        repeatable: offered.definition().repeatable,
    }
}

impl Turns {
    /// Carries out the action of an approved card, and returns when it has ended or its time is
    /// over. That can take 15 minutes, so every card needs a task of its own. Repeating the call
    /// and dropping it are both safe.
    ///
    /// An action that cannot start, for example without its account, is tried again until its
    /// approval is too old.
    pub async fn act(&self, approved: &Approved) -> Result<(), Error> {
        let Approved { tenant, card } = approved;
        for _ in 0..MAX_CONFLICTS {
            let row = self.bots.card(tenant, card).await?;
            let row = row.ok_or(Error::NotFound)?;
            let thread = &row.about.thread;
            let Proposal::Action(action) = &row.proposal else {
                return Ok(());
            };
            if !matches!(
                self.step(tenant, thread, card).await?,
                Some(Step::Approved { .. })
            ) {
                return Ok(());
            }
            let offered = self.actions.registry.action(&action.kind.action).ok();
            let offer =
                offered.map(|offered| Offer::new(kind(offered), offered.definition().limit_ms));
            let mut random = [0; 16];
            self.actions.environment.fill_random(&mut random);
            let act = Act {
                card: card.clone(),
                new: new_turn(card.as_str())?,
                claim: ClaimId::new(name(&format!("{random:?}"), "claim", 0)).map_err(backend)?,
                offer: offer.transpose().map_err(backend)?,
            };
            let now = self.actions.environment.now();
            let Claim { rows, checks } = match self.bots.claim(tenant, &act, now).await {
                Ok(Some(claim)) => claim,
                // Its card has ended, or somebody else was faster.
                Ok(None) | Err(Error::Refused(Refusal::CardNotReady)) => return Ok(()),
                Err(error) => return Err(error),
            };
            let request = ActionRequest {
                key: card.to_string(),
                action: action.kind.action.clone(),
                contract: byok_kernel::Digest::new(action.kind.contract.as_str())
                    .map_err(backend)?,
                input: action.draft.clone(),
                connection: action.target.connection().map(Into::into),
            };
            let start = self.actions.start(tenant, request, rows, checks);
            let started = self.stops.unless_stopped(tenant, card, start).await;
            match started {
                // After a stop `Actions::advance` finds out what became of it. Another call for the
                // same card goes on.
                None | Some(Ok(_)) => return Ok(()),
                Some(Err(StartError::Store(error))) => {
                    let step = self.step(tenant, thread, card).await?;
                    let is_ours =
                        matches!(step, Some(Step::Acting { claim, .. }) if claim == act.claim);
                    if !matches!(error, StoreError::Conflict) {
                        return Err(error.into());
                    }
                    // It did start, and the store said so too late.
                    if is_ours {
                        return Ok(());
                    }
                }
                Some(Err(error)) => {
                    let later = now.saturating_add(PAUSE_MS);
                    self.bots.postpone(tenant, thread, now, later).await?;
                    return Err(error.into());
                }
            }
        }
        Err(StoreError::Conflict.into())
    }

    async fn step(
        &self,
        tenant: &TenantId,
        thread: &ThreadId,
        card: &CardId,
    ) -> Result<Option<Step>, StoreError> {
        let thread = self.bots.thread(tenant, thread).await?;
        let asks = thread.iter().flat_map(|thread| thread.asks());
        let mut steps = asks.filter_map(|ask| match ask {
            Ask::Card { card: it, step, .. } if it == card => Some(step.clone()),
            Ask::Card { .. } | Ask::Question { .. } => None,
        });
        Ok(steps.next())
    }
}

/// The actions that this process carries out now.
#[derive(Clone, Default)]
pub(super) struct Stops(Arc<Mutex<BTreeMap<(TenantId, CardId), Stop>>>);

#[derive(Default)]
struct Stop {
    is_wanted: bool,
    waker: Option<Waker>,
}

impl fmt::Debug for Stops {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Stops").finish_non_exhaustive()
    }
}

impl Stops {
    fn all(&self) -> MutexGuard<'_, BTreeMap<(TenantId, CardId), Stop>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Another process of the Host does not hear of it, and there the action goes on to its end.
    pub fn stop(&self, tenant: &TenantId, card: &CardId) {
        let waker = self
            .all()
            .get_mut(&(tenant.clone(), card.clone()))
            .and_then(|stop| {
                stop.is_wanted = true;
                stop.waker.take()
            });
        if let Some(waker) = waker {
            waker.wake();
        }
    }

    /// Drops the work when somebody stops it, or when this process does it already.
    async fn unless_stopped<T>(
        &self,
        tenant: &TenantId,
        card: &CardId,
        work: impl Future<Output = T>,
    ) -> Option<T> {
        struct Forget<'a>(&'a Stops, (TenantId, CardId));
        impl Drop for Forget<'_> {
            fn drop(&mut self) {
                self.0.all().remove(&self.1);
            }
        }
        let key = (tenant.clone(), card.clone());
        match self.all().entry(key.clone()) {
            Entry::Occupied(_) => return None,
            Entry::Vacant(free) => free.insert(Stop::default()),
        };
        let forget = Forget(self, key);
        let mut work = pin!(work);
        poll_fn(|context| {
            if let Some(stop) = self.all().get_mut(&forget.1) {
                if stop.is_wanted {
                    return Poll::Ready(None);
                }
                stop.waker = Some(context.waker().clone());
            }
            work.as_mut().poll(context).map(Some)
        })
        .await
    }
}

/// Tells the card of an action how it ended.
pub(super) struct Cards {
    pub store: Arc<dyn RunStore>,
    pub environment: Arc<dyn Environment>,
}

#[async_trait]
impl Asker for Cards {
    async fn ended(
        &self,
        tenant: &TenantId,
        request: &ActionRequest,
        ending: &Ending,
    ) -> Result<Vec<RowChange>, StoreError> {
        if request.action == channel::SEND {
            let now = self.environment.now();
            return channel::ended(&*self.store, tenant, request, ending, now).await;
        }
        let card = CardId::new(request.key.as_str()).map_err(backend)?;
        let report = match ending.clone() {
            Ending::Done { receipt } => ActionReport::Done {
                result: Some(receipt),
            },
            Ending::NotDone { why } => ActionReport::Failed { error: why },
            Ending::Unknown => ActionReport::NotFoundOut,
        };
        let new = new_turn(card.as_str())?;
        let now = self.environment.now();
        let end = end_of_action(&*self.store, tenant, &card, &new, report, now).await;
        let end = match end {
            Ok(Some(end)) => end,
            // It came too late to change something.
            Ok(None) | Err(Error::Refused(_)) => return Ok(Vec::new()),
            Err(error) => return Err(error.into()),
        };
        let mut rows = end.rows;
        if end.is_late {
            let new = Some(Item::Card(card));
            rows.extend(News::after(&*self.store, tenant, &end.thread, &[], new).await?);
        }
        Ok(rows)
    }
}
