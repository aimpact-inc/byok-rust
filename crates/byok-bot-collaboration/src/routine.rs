//! Work that a Bot starts by itself at planned times.
//!
//! A [`Routine`] has a thread of its own, with the same id. Its row says when it starts next, and
//! that time moves on in the commit that starts the turn, so each time starts at most once. After
//! the Host was down only the latest missed time starts.

use crate::content::{digest_of, name};
use crate::rules::{Authority, Refusal, Reply, Title};
use crate::store::rows::{Record, change};
use crate::store::{Bots, Call, Error as BotError, Intent, NEWEST_FIRST, Request};
use crate::table::{self, backend, check, load};
use crate::{BotId, PersonId, ThreadId, TurnId};
use byok_host::schedule::Schedule;
use byok_kernel::TenantId;
use byok_store::StoreError;
use byok_store::runs::{Place, RowChange, RunStore, WakingRow};
use serde::{Deserialize, Serialize};

/// Routines of one Bot that have not ended.
pub const OPEN_MAX: usize = 8;
pub const PROMPT_MAX_CHARS: usize = 500;
/// A start that comes later than this after its time says so.
const LATE_MS: u64 = 60_000;
/// Nobody wants a missed start that is older.
const MISSED_MS: u64 = 7 * 24 * 60 * 60 * 1000;
const MAX_CONFLICTS: usize = 32;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Routine {
    /// Of its thread too.
    pub id: ThreadId,
    pub bot: BotId,
    pub created_at: u64,
    pub lifecycle: Lifecycle,
    pub schedule: Schedule,
    pub prompt: String,
    /// Of whoever made it. A change by somebody else does not raise it.
    pub authority: Authority,
    /// When it starts next. `None` when it is paused or has ended.
    pub next: Option<u64>,
    /// The latest time that has passed.
    pub last: Option<Passed>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Lifecycle {
    Active,
    /// It makes up for nothing that it misses.
    Paused,
    /// Final.
    Ended,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Passed {
    pub planned: u64,
    pub became: Became,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "became", rename_all = "snake_case")]
pub enum Became {
    Turn {
        turn: TurnId,
        is_late: bool,
    },
    /// It started nothing, for example because the Bot is paused.
    Nothing {
        why: String,
    },
}

impl Record for Routine {
    const AREA: &'static str = "bot.routine";

    fn key(&self) -> String {
        self.id.to_string()
    }

    fn places(&self) -> Vec<Place> {
        vec![Place {
            index: "bot".into(),
            group: self.bot.to_string(),
            at: NEWEST_FIRST.saturating_sub(self.created_at),
        }]
    }

    fn wake(&self) -> Option<u64> {
        self.next
    }
}

/// The routines of a Bot that have not ended. Everybody who opens one writes this row, so two at
/// the same time cannot go over [`OPEN_MAX`].
#[derive(Serialize, Deserialize)]
struct Open {
    bot: BotId,
    routines: Vec<ThreadId>,
}

impl Record for Open {
    const AREA: &'static str = "bot.routines";

    fn key(&self) -> String {
        self.bot.to_string()
    }
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("there is no such Bot or routine")]
    NotFound,
    #[error("only the owner of the Bot can do this")]
    NotTheOwner,
    #[error("the id is already used for something else")]
    IdTaken,
    #[error("the routine has ended")]
    Ended,
    #[error("a Bot has at most {OPEN_MAX} routines")]
    TooMany,
    #[error("the prompt of a routine has 1 to {PROMPT_MAX_CHARS} characters and is not blank")]
    Prompt,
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
    pub prompt: String,
}

/// It holds for the next start. What runs goes on as it began.
#[derive(Clone, Debug)]
pub enum Edit {
    Schedule(Schedule),
    Prompt(String),
    Pause,
    /// From now on. What it missed is over.
    Resume,
    End,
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

fn fit(prompt: &str) -> Result<(), Error> {
    if prompt.trim().is_empty() || prompt.chars().count() > PROMPT_MAX_CHARS {
        return Err(Error::Prompt);
    }
    Ok(())
}

/// The first line of the prompt, as far as it fits.
fn title(prompt: &str) -> Result<Title, StoreError> {
    let line = prompt.trim().lines().next().unwrap_or_default();
    let title: String = line.chars().take(Title::MAX_CHARS).collect();
    Title::new(title).map_err(backend)
}

impl Routine {
    /// The latest time that has come, when it is not too old.
    fn missed(&self, now: u64) -> Option<u64> {
        let oldest = now.saturating_sub(MISSED_MS);
        let mut time = self.next.filter(|at| *at >= oldest);
        if time.is_none() {
            time = self.schedule.next(oldest.saturating_sub(1));
        }
        let mut latest = None;
        while let Some(at) = time.filter(|at| *at <= now) {
            latest = Some(at);
            time = self.schedule.next(at);
        }
        latest
    }

    fn edited(&self, edit: &Edit, now: u64) -> Self {
        let mut next = self.clone();
        match edit {
            Edit::Schedule(schedule) if *schedule == self.schedule => return next,
            Edit::Schedule(schedule) => next.schedule = schedule.clone(),
            Edit::Prompt(prompt) => {
                next.prompt.clone_from(prompt);
                return next;
            }
            Edit::Pause => next.lifecycle = Lifecycle::Paused,
            Edit::Resume if self.lifecycle == Lifecycle::Active => return next,
            Edit::Resume => next.lifecycle = Lifecycle::Active,
            Edit::End => next.lifecycle = Lifecycle::Ended,
        }
        next.next = match next.lifecycle {
            Lifecycle::Active => next.schedule.next(now),
            Lifecycle::Paused | Lifecycle::Ended => None,
        };
        next
    }
}

/// What the turn is asked. The owner and the Bot both read when it should have started.
fn request(routine: &Routine, planned: u64, is_late: bool) -> String {
    let prompt = &routine.prompt;
    if !is_late {
        return prompt.clone();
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
            None => Err(Error::NotFound),
            Some(owner) if owner == *by => Ok(()),
            Some(_) => Err(Error::NotTheOwner),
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
        table::newest(self.store(), tenant, "bot", bot.as_str(), limit).await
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
        fit(&new.prompt)?;
        let New {
            id,
            bot,
            schedule,
            prompt,
        } = new;
        let digest = digest_of(&(bot, schedule, prompt));
        for _ in 0..MAX_CONFLICTS {
            let open = load::<Open>(self.store(), tenant, bot.as_str()).await?;
            let is_new = load::<Routine>(self.store(), tenant, id.as_str())
                .await?
                .is_none();
            let basis = open.iter().map(|(open, revision)| check(open, *revision));
            let basis = basis.collect();
            let revision = open.as_ref().map(|(_, revision)| *revision);
            let mut routines = open.map(|(open, _)| open.routines).unwrap_or_default();
            // A repetition gets its answer from the receipt, however many there are now.
            if is_new && routines.len() >= OPEN_MAX {
                return Err(Error::TooMany);
            }
            routines.push(id.clone());
            let routine = Routine {
                id: id.clone(),
                bot: bot.clone(),
                created_at: now,
                lifecycle: Lifecycle::Active,
                schedule: schedule.clone(),
                prompt: prompt.clone(),
                authority: Authority::Owner,
                next: schedule.next(now),
                last: None,
            };
            let bot = bot.clone();
            let open = Open {
                bot: bot.clone(),
                routines,
            };
            let call = Call {
                request: Some(Request {
                    key: format!("routine/{id}"),
                    digest: digest.clone(),
                }),
                basis,
                beside: vec![change(&routine, None)?, change(&open, revision)?],
                intent: Intent::OpenThread {
                    bot,
                    id: id.clone(),
                    routine: true,
                    title: title(prompt)?,
                    provider: None,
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
        if let Edit::Prompt(prompt) = edit {
            fit(prompt)?;
        }
        for _ in 0..MAX_CONFLICTS {
            let found = load::<Routine>(self.store(), tenant, id.as_str()).await?;
            let (routine, revision) = found.ok_or(Error::NotFound)?;
            self.of_owner(tenant, &routine.bot, by).await?;
            if routine.lifecycle == Lifecycle::Ended {
                return match edit {
                    Edit::End => Ok(()),
                    Edit::Schedule(_) | Edit::Prompt(_) | Edit::Pause | Edit::Resume => {
                        Err(Error::Ended)
                    }
                };
            }
            let next = routine.edited(edit, now);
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
            && let Some((mut open, revision)) =
                load::<Open>(self.store(), tenant, next.bot.as_str()).await?
        {
            open.routines.retain(|id| *id != next.id);
            rows.push(change(&open, Some(revision))?);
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
            let due = found.filter(|(routine, _)| routine.next.is_some_and(|at| at <= now));
            let Some((routine, revision)) = due else {
                return Ok(());
            };
            let mut next = Routine {
                next: routine.schedule.next(now),
                ..routine.clone()
            };
            let Some(planned) = routine.missed(now) else {
                let rows = vec![change(&next, Some(revision))?];
                if table::write(self.store(), tenant, Vec::new(), rows).await? {
                    return Ok(());
                }
                continue;
            };
            let is_late = now - planned > LATE_MS;
            let turn = name(id, &format!("start/{planned}"), 0);
            let turn = TurnId::new(turn).map_err(backend)?;
            next.last = Some(Passed {
                planned,
                became: Became::Turn {
                    turn: turn.clone(),
                    is_late,
                },
            });
            let call = Call {
                basis: vec![check(&routine, revision)],
                beside: vec![change(&next, Some(revision))?],
                ..Call::of_host(Intent::Trigger {
                    thread: routine.id.clone(),
                    new: turn,
                    request: request(&routine, planned, is_late),
                    authority: routine.authority,
                })
            };
            let refused = match self.bots.execute(tenant, &call, now).await {
                Ok(Reply::Turn(_)) => return Ok(()),
                Ok(_) => return Err(BotError::IdTaken.into()),
                Err(BotError::Outdated | BotError::Store(StoreError::Conflict)) => continue,
                Err(BotError::Refused(refused)) => refused,
                Err(error) => return Err(error.into()),
            };
            next.last = Some(Passed {
                planned,
                became: Became::Nothing {
                    why: refused.to_string(),
                },
            });
            // Such a Bot never comes back.
            if refused == Refusal::BotArchived {
                next = next.edited(&Edit::End, now);
            }
            let rows = self.rows(tenant, &next, revision).await?;
            if table::write(self.store(), tenant, Vec::new(), rows).await? {
                return Ok(());
            }
        }
        Err(StoreError::Conflict.into())
    }
}
