//! Work that a Bot starts by itself at planned times.
//!
//! A [`Routine`] has a thread of its own, with the same id. Its row says when it starts next, and
//! that time moves on in the commit that starts the turn, so each time starts at most once. After
//! the Host was down only the latest missed time starts.

use crate::content::{digest_of, name};
use crate::rules::{
    Authority, Became, Come, Edit, Lifecycle, OpenRoutines, Prompt, ProviderAvailability, Refusal,
    Reply, Routine, Start, WorkClass, event_work_class,
};
use crate::store::rows::{Record, change};
use crate::store::{Bots, Call, Error as BotError, Intent, NEWEST_FIRST, Request};
use crate::table::{self, backend, check, load};
use crate::{BotId, PersonId, ThreadId, TurnId};
use byok_host::schedule::Schedule;
use byok_kernel::TenantId;
use byok_store::StoreError;
use byok_store::runs::{Place, RowChange, RunStore, WakingRow};

const MAX_CONFLICTS: usize = 32;

impl Routine {
    /// The index of the routines of a Bot, the newest first.
    pub(crate) const BOT: &'static str = "bot";
}

impl Record for Routine {
    const AREA: &'static str = "bot.routine";

    fn key(&self) -> String {
        self.id.to_string()
    }

    fn places(&self) -> Vec<Place> {
        vec![Place {
            index: Self::BOT.into(),
            group: self.bot.to_string(),
            at: NEWEST_FIRST.saturating_sub(self.created_at),
        }]
    }

    fn wake(&self) -> Option<u64> {
        self.next
    }
}

impl Record for OpenRoutines {
    const AREA: &'static str = "bot.routines";

    fn key(&self) -> String {
        self.bot.to_string()
    }
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("there is no such Bot or routine")]
    NotFound,
    #[error("the id is already used for something else")]
    IdTaken,
    #[error("the Bot has enough routines")]
    TooMany,
    #[error(transparent)]
    Bot(#[from] BotError),
    #[error(transparent)]
    Store(#[from] StoreError),
}

/// What makes a routine. The product makes the id, and a repetition has the same one.
#[derive(Clone, Debug)]
pub struct New {
    pub id: ThreadId,
    pub bot: BotId,
    pub schedule: Schedule,
    pub prompt: Prompt,
    /// Optional explicit class; `None` resolves to `WorkClass::Maintenance`, never `Required`.
    pub work_class: Option<WorkClass>,
}

/// Whether the thread has a routine that has not ended. Such a thread stays open.
pub(crate) async fn is_active(
    store: &dyn RunStore,
    tenant: &TenantId,
    thread: &ThreadId,
) -> Result<bool, StoreError> {
    let routine = load::<Routine>(store, tenant, thread.as_str()).await?;
    Ok(routine.is_some_and(|(routine, _)| routine.lifecycle != Lifecycle::Ended))
}

/// What the turn is asked. The owner and the Bot both read when it should have started.
fn request(routine: &Routine, Start { planned, is_late }: Start) -> String {
    let prompt = routine.prompt.as_str();
    if !is_late {
        return prompt.into();
    }
    let planned = routine.schedule.local(planned);
    format!(
        "{prompt}\n\n(Planned for {planned}. It starts late, and starts that were missed before it are left out.)"
    )
}

/// The routines of all Bots.
#[derive(Clone, Debug)]
pub struct Routines {
    bots: Bots,
}

impl Routines {
    pub fn new(bots: Bots) -> Self {
        Self { bots }
    }

    fn store(&self) -> &dyn RunStore {
        self.bots.store()
    }

    async fn of_owner(&self, tenant: &TenantId, bot: &BotId, by: &PersonId) -> Result<(), Error> {
        match table::owner(self.store(), tenant, bot).await? {
            Some(owner) if owner == *by => Ok(()),
            // Nobody else learns that it exists.
            Some(_) | None => Err(Error::NotFound),
        }
    }

    pub async fn get(
        &self,
        tenant: &TenantId,
        id: &ThreadId,
    ) -> Result<Option<Routine>, StoreError> {
        let routine = load::<Routine>(self.store(), tenant, id.as_str()).await?;
        Ok(routine.map(|(routine, _)| routine))
    }

    /// The routines of a Bot, the newest first, with those that have ended.
    pub async fn list(
        &self,
        tenant: &TenantId,
        bot: &BotId,
        limit: u32,
    ) -> Result<Vec<Routine>, StoreError> {
        table::newest(self.store(), tenant, Routine::BOT, bot.as_str(), limit).await
    }

    /// Makes a routine and its thread. Repeating the call changes nothing.
    pub async fn create(
        &self,
        tenant: &TenantId,
        by: &PersonId,
        new: &New,
        now: u64,
    ) -> Result<(), Error> {
        self.of_owner(tenant, &new.bot, by).await?;
        let New {
            id,
            bot,
            schedule,
            prompt,
            work_class,
        } = new;
        let work_class = event_work_class(*work_class);
        let digest = digest_of(&(bot, schedule, prompt, work_class));
        for _ in 0..MAX_CONFLICTS {
            let found = load::<OpenRoutines>(self.store(), tenant, bot.as_str()).await?;
            let basis = found.iter().map(|(open, revision)| check(open, *revision));
            let basis = basis.collect();
            let (open, revision) = match found {
                Some((open, revision)) => (open, Some(revision)),
                None => (OpenRoutines::none(bot.clone()), None),
            };
            let open = match open.with(id) {
                Some(open) => open,
                // A repetition gets its answer from the receipt, however many there are now.
                None if self.get(tenant, id).await?.is_some() => open,
                None => return Err(Error::TooMany),
            };
            let (schedule, prompt) = (schedule.clone(), prompt.clone());
            let title = prompt.title();
            let owner = Authority::Owner;
            let routine = Routine::new(
                id.clone(),
                bot.clone(),
                schedule,
                prompt,
                owner,
                work_class,
                now,
            );
            let call = Call {
                request: Some(Request {
                    key: format!("routine/{id}"),
                    digest: digest.clone(),
                }),
                basis,
                beside: vec![change(&routine, None)?, change(&open, revision)?],
                intent: Intent::OpenThread {
                    bot: bot.clone(),
                    id: id.clone(),
                    routine: true,
                    title,
                    provider: None,
                    availability: ProviderAvailability::Available,
                },
            };
            match self.bots.execute(tenant, &call, now).await {
                Ok(_) => return Ok(()),
                Err(BotError::Outdated | BotError::Store(StoreError::Conflict)) => {}
                Err(BotError::IdTaken | BotError::Refused(Refusal::RequestReused)) => {
                    return Err(Error::IdTaken);
                }
                Err(error) => return Err(error.into()),
            }
        }
        Err(StoreError::Conflict.into())
    }

    /// Changes a routine for its owner. Repeating the call changes nothing more.
    pub async fn edit(
        &self,
        tenant: &TenantId,
        by: &PersonId,
        id: &ThreadId,
        edit: &Edit,
        now: u64,
    ) -> Result<(), Error> {
        for _ in 0..MAX_CONFLICTS {
            let found = load::<Routine>(self.store(), tenant, id.as_str()).await?;
            let (routine, revision) = found.ok_or(Error::NotFound)?;
            self.of_owner(tenant, &routine.bot, by).await?;
            let next = routine.edited(edit, Authority::Owner, now);
            let next = next.map_err(BotError::Refused)?;
            if next == routine {
                return Ok(());
            }
            let rows = self.rows(tenant, &next, revision).await?;
            if table::write(self.store(), tenant, Vec::new(), rows).await? {
                return Ok(());
            }
        }
        Err(StoreError::Conflict.into())
    }

    /// A routine that has ended leaves the list of its Bot in the same commit.
    async fn rows(
        &self,
        tenant: &TenantId,
        next: &Routine,
        revision: u64,
    ) -> Result<Vec<RowChange>, StoreError> {
        let mut rows = vec![change(next, Some(revision))?];
        if next.lifecycle == Lifecycle::Ended
            && let Some((open, revision)) =
                load::<OpenRoutines>(self.store(), tenant, next.bot.as_str()).await?
        {
            rows.push(change(&open.without(&next.id), Some(revision))?);
        }
        Ok(rows)
    }

    /// The first time at which a routine starts. It can lie in the past.
    pub async fn next_wake(&self) -> Result<Option<u64>, StoreError> {
        let area = Routine::AREA;
        let rows = self.store().waking_rows(area, u64::MAX, None, 1).await?;
        Ok(rows.first().map(|row| row.at))
    }

    /// Starts what is due, in all tenants. One that fails stops no other one, and stays due.
    pub async fn advance(&self, now: u64) -> Result<Vec<(WakingRow, Error)>, StoreError> {
        let mut failed = Vec::new();
        for row in table::due(self.store(), Routine::AREA, now).await? {
            if let Err(error) = self.start(&row.tenant, &row.key, now).await {
                failed.push((row, error));
            }
        }
        Ok(failed)
    }

    async fn start(&self, tenant: &TenantId, id: &str, now: u64) -> Result<(), Error> {
        for _ in 0..MAX_CONFLICTS {
            let found = load::<Routine>(self.store(), tenant, id).await?;
            let Some((routine, revision)) = found else {
                return Ok(());
            };
            let next = match routine.come(now) {
                None => return Ok(()),
                Some(Come::TooOld) => routine.passed(None, now),
                Some(Come::Start(start)) => {
                    match self.trigger(tenant, &routine, revision, start, now).await {
                        Ok(()) => return Ok(()),
                        Err(BotError::Outdated | BotError::Store(StoreError::Conflict)) => continue,
                        Err(BotError::Refused(why)) => routine.refused(start, why, now),
                        Err(error) => return Err(error.into()),
                    }
                }
            };
            let rows = self.rows(tenant, &next, revision).await?;
            if table::write(self.store(), tenant, Vec::new(), rows).await? {
                return Ok(());
            }
        }
        Err(StoreError::Conflict.into())
    }

    /// Starts the turn, and moves the routine on in the same commit.
    async fn trigger(
        &self,
        tenant: &TenantId,
        routine: &Routine,
        revision: u64,
        start: Start,
        now: u64,
    ) -> Result<(), BotError> {
        let turn = name(routine.id.as_str(), &format!("start/{}", start.planned), 0);
        let turn = TurnId::new(turn).map_err(backend)?;
        let became = Became::Turn {
            turn: turn.clone(),
            is_late: start.is_late,
        };
        let next = routine.passed(Some((start, became)), now);
        let call = Call {
            basis: vec![check(routine, revision)],
            beside: vec![change(&next, Some(revision))?],
            ..Call::of_host(Intent::Trigger {
                thread: routine.id.clone(),
                new: turn,
                request: request(routine, start),
                authority: routine.authority,
                audience: crate::rules::Audience::DirectOwner,
                work_class: routine.work_class,
            })
        };
        let Reply::Turn(_) = self.bots.execute(tenant, &call, now).await? else {
            return Err(BotError::IdTaken);
        };
        Ok(())
    }
}
