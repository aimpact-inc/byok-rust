//! What an interface shows of the Bots of one person.
//!
//! Every view is made from the stored rows at the time of the read, and [`Thread::status`] decides
//! what a thread shows. To everybody but the owner of a Bot, nothing of it exists. A read finds each
//! entry by an index, so it costs the same however long the history is, and it never counts:
//! [`Page::next`] only says that there is more.
//!
//! A view needs several reads, and a row can change between two of them. So call
//! [`RunStore::listen_tenant`] first, then read, and read again when the news came in between. Also
//! read again after some time without news, as it says there.
//!
//! No row holds what only a Host knows at the moment: whether a running agent asks for permission to
//! use a tool, what is left of a quota, and what a turn that waits for a slot waits for.

use crate::messaging::UNDELIVERED;
use crate::rules::messaging::Delivery;
use crate::rules::{
    Bot, Card, CardEnd, Live, Origin, Question, QuestionEnd, Reactions, Routine, Rule, Status,
    Thread, Turn, TurnEnd,
};
use crate::store::rows::{Record, TURN, Work};
use crate::store::{Error, Find, NEWEST_FIRST};
use crate::table::load;
use crate::turns::{Answer, Profile};
use crate::{BotId, PersonId, ThreadId, TurnId};
use byok_kernel::{AttemptId, TenantId};
use byok_store::runs::RunStore;
use std::fmt;
use std::sync::Arc;

/// The most entries of a page, whatever the caller asks for.
pub const PAGE_MAX: u32 = 50;
/// How long an action whose end nobody knows stays in [`Views::unclear`].
pub const UNCLEAR_MS: u64 = 30 * 24 * 60 * 60 * 1000;
/// Characters of [`ThreadView::words`].
pub const WORDS_MAX: usize = 200;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Page<T, C = Cursor> {
    pub items: Vec<T>,
    /// Where the next page begins. `None` when nothing is left in this direction.
    pub next: Option<C>,
}

/// The place of an entry in a list. It holds for the list that gave it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Cursor {
    at: u64,
    key: String,
}

impl Cursor {
    /// Before everything that is not newer than this, in a list with the newest first.
    fn since(time: u64) -> Self {
        Self {
            at: NEWEST_FIRST.saturating_sub(time),
            key: String::new(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BotView {
    pub profile: Profile,
    pub bot: Bot,
    pub main: ThreadView,
    /// The newest turn of the main thread.
    pub latest: Option<TurnView>,
    /// A turn waits or runs in one of its threads.
    pub has_work: bool,
    /// Something is in [`Views::threads`] for [`Listed::NeedsYou`], in [`Views::unclear`] or in
    /// [`Views::undelivered`].
    pub needs_you: bool,
    /// Something is in [`Views::threads`] for [`Listed::Unseen`].
    pub has_results: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ThreadView {
    pub thread: Thread,
    pub status: Status,
    /// The beginning of the last answer.
    pub words: Option<String>,
    /// When its routine starts next.
    pub next_run_at: Option<u64>,
}

/// Threads of a Bot that go together.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Listed {
    /// All beside the main one, open and closed.
    All,
    /// Those that show [`Status::NeedsYou`], also the main one: with a question, a card, a turn that
    /// failed, or one that cannot start.
    NeedsYou,
    /// Those that show [`Status::ReadyForReview`].
    Unseen,
}

/// One turn as it is stored. What it waits for, which run it has and where its open cards and
/// questions stand is in its thread: see [`Thread::queue`], [`Thread::running`] and
/// [`Thread::asks`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TurnView {
    pub turn: Turn,
    pub end: Option<TurnEnd>,
    pub answer: Option<Answer>,
    /// To the messages of the turn.
    pub reactions: Option<Reactions>,
    /// What it asked the owner.
    pub cards: Vec<CardView>,
    pub questions: Vec<QuestionView>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CardView {
    pub card: Card,
    pub end: Option<CardEnd>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct QuestionView {
    pub question: Question,
    pub end: Option<QuestionEnd>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RoutineView {
    pub routine: Routine,
    pub thread: ThreadView,
}

/// Which turns of a thread to read, by [`Turn::ordinal`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Which {
    Newest,
    Before(u64),
    After(u64),
}

/// What somebody knows of a turn.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Known<'a> {
    Turn(&'a TurnId),
    /// An attempt of its run, which a device names as its task.
    Attempt(&'a AttemptId),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Located {
    pub bot: BotId,
    pub thread: ThreadId,
    pub turn: TurnId,
}

#[derive(Clone)]
pub struct Views {
    store: Arc<dyn RunStore>,
}

impl fmt::Debug for Views {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Views").finish_non_exhaustive()
    }
}

impl Views {
    pub fn new(store: Arc<dyn RunStore>) -> Self {
        Self { store }
    }

    /// All Bots of a person, also those that he stopped, in the order of their ids.
    pub async fn bots(
        &self,
        tenant: &TenantId,
        person: &PersonId,
        now: u64,
        after: Option<&Cursor>,
        limit: u32,
    ) -> Result<Page<BotView>, Error> {
        let place = (Profile::OWNER, person.as_str());
        let keys = self.keys::<Profile>(tenant, place, after, limit).await?;
        let mut items = Vec::new();
        for Cursor { key, .. } in keys.items {
            let profile = self.need::<Profile>(tenant, &key).await?;
            // A crash can leave a profile without its Bot. See `Turns::create`.
            let Some(bot) = self.get::<Bot>(tenant, &key).await? else {
                continue;
            };
            let main = self.need::<Thread>(tenant, bot.main().as_str()).await?;
            let latest = self.turns_of(tenant, &main, Which::Newest, 1).await?;
            items.push(BotView {
                profile,
                latest: latest.items.into_iter().next(),
                has_work: self.has_any(tenant, Find::WithWork(bot.id())).await?,
                needs_you: self.needs_you(tenant, bot.id(), now).await?,
                has_results: self.has_any(tenant, Find::Unseen(bot.id())).await?,
                main: self.view(tenant, main).await?,
                bot,
            });
        }
        Ok(Page {
            items,
            next: keys.next,
        })
    }

    /// The thread in which something happened last is first. One that changes between two pages can
    /// come twice or not at all.
    pub async fn threads(
        &self,
        tenant: &TenantId,
        person: &PersonId,
        (bot, listed): (&BotId, Listed),
        after: Option<&Cursor>,
        limit: u32,
    ) -> Result<Page<ThreadView>, Error> {
        self.owned(tenant, person, bot).await?;
        let what = match listed {
            Listed::All => Find::All(bot),
            Listed::NeedsYou => Find::NeedsYou(bot),
            Listed::Unseen => Find::Unseen(bot),
        };
        let keys = self.keys::<Thread>(tenant, what.index(), after, limit);
        let keys = keys.await?;
        let mut items = Vec::new();
        for Cursor { key, .. } in keys.items {
            let thread = self.need(tenant, &key).await?;
            items.push(self.view(tenant, thread).await?);
        }
        Ok(Page {
            items,
            next: keys.next,
        })
    }

    /// Actions of the last [`UNCLEAR_MS`] of which nobody knows whether they happened, the newest
    /// first. An older one still says so in its thread.
    pub async fn unclear(
        &self,
        tenant: &TenantId,
        person: &PersonId,
        bot: &BotId,
        now: u64,
        after: Option<&Cursor>,
        limit: u32,
    ) -> Result<Page<CardView>, Error> {
        self.owned(tenant, person, bot).await?;
        let keys = self.unclear_keys(tenant, bot, now, after, limit).await?;
        let mut items = Vec::new();
        for Cursor { key, .. } in keys.items {
            items.push(self.card(tenant, &key).await?);
        }
        Ok(Page {
            items,
            next: keys.next,
        })
    }

    /// Messages of a Bot that did not arrive, or perhaps not, and that the owner can send again
    /// with [`Messaging::again`](crate::messaging::Messaging::again). The newest first.
    pub async fn undelivered(
        &self,
        tenant: &TenantId,
        person: &PersonId,
        bot: &BotId,
        now: u64,
        after: Option<&Cursor>,
        limit: u32,
    ) -> Result<Page<Delivery>, Error> {
        self.owned(tenant, person, bot).await?;
        let from = Cursor::since(now);
        let keys = self.keys::<Delivery>(
            tenant,
            (UNDELIVERED, bot.as_str()),
            after.or(Some(&from)),
            limit,
        );
        self.rows(tenant, keys.await?).await
    }

    /// What a person allowed for good, the newest first.
    pub async fn rules(
        &self,
        tenant: &TenantId,
        person: &PersonId,
        after: Option<&Cursor>,
        limit: u32,
    ) -> Result<Page<Rule>, Error> {
        let place = (Rule::OWNER, person.as_str());
        let keys = self.keys::<Rule>(tenant, place, after, limit).await?;
        self.rows(tenant, keys).await
    }

    /// The routines of a Bot, also those that ended, the newest first.
    pub async fn routines(
        &self,
        tenant: &TenantId,
        person: &PersonId,
        bot: &BotId,
        after: Option<&Cursor>,
        limit: u32,
    ) -> Result<Page<RoutineView>, Error> {
        self.owned(tenant, person, bot).await?;
        let place = (Routine::BOT, bot.as_str());
        let keys = self.keys::<Routine>(tenant, place, after, limit).await?;
        let mut items = Vec::new();
        for Cursor { key, .. } in keys.items {
            let thread = self.need(tenant, &key).await?;
            items.push(RoutineView {
                routine: self.need(tenant, &key).await?,
                thread: self.view(tenant, thread).await?,
            });
        }
        Ok(Page {
            items,
            next: keys.next,
        })
    }

    /// Turns of a Bot that wanted to do something while it only observes, the newest first. The end
    /// of each says what it was.
    pub async fn observed(
        &self,
        tenant: &TenantId,
        person: &PersonId,
        bot: &BotId,
        after: Option<&Cursor>,
        limit: u32,
    ) -> Result<Page<TurnView>, Error> {
        self.owned(tenant, person, bot).await?;
        let place = (TurnEnd::OBSERVED, bot.as_str());
        let keys = self.keys::<TurnEnd>(tenant, place, after, limit).await?;
        let mut items = Vec::new();
        for Cursor { key, .. } in keys.items {
            items.push(self.turn(tenant, &key).await?);
        }
        Ok(Page {
            items,
            next: keys.next,
        })
    }

    pub async fn thread(
        &self,
        tenant: &TenantId,
        person: &PersonId,
        thread: &ThreadId,
    ) -> Result<ThreadView, Error> {
        let thread = self.owned_thread(tenant, person, thread).await?;
        self.view(tenant, thread).await
    }

    /// Turns of a thread, always the oldest first. Their order never changes.
    pub async fn turns(
        &self,
        tenant: &TenantId,
        person: &PersonId,
        thread: &ThreadId,
        which: Which,
        limit: u32,
    ) -> Result<Page<TurnView, Which>, Error> {
        let thread = self.owned_thread(tenant, person, thread).await?;
        self.turns_of(tenant, &thread, which, limit).await
    }

    /// The attempt that the running turn of a thread waits for. `None` when nothing runs, and
    /// between two attempts.
    pub async fn attempt(
        &self,
        tenant: &TenantId,
        person: &PersonId,
        thread: &ThreadId,
    ) -> Result<Option<AttemptId>, Error> {
        let thread = self.owned_thread(tenant, person, thread).await?;
        let Some(running) = thread.running() else {
            return Ok(None);
        };
        let run = self.store.load_run(tenant, &running.run).await?;
        Ok(run.and_then(|run| run.attempt()))
    }

    pub async fn locate(
        &self,
        tenant: &TenantId,
        person: &PersonId,
        known: Known<'_>,
    ) -> Result<Located, Error> {
        let (thread, turn) = match known {
            Known::Turn(turn) => {
                let turn = self.need::<Turn>(tenant, turn.as_str()).await?;
                (turn.thread, turn.id)
            }
            Known::Attempt(attempt) => {
                let attempt = self.store.load(tenant, attempt).await?;
                let run = attempt.as_ref().and_then(|attempt| attempt.value.run());
                let run = run.ok_or(Error::NotFound)?;
                let work = self.need::<Work>(tenant, run.as_str()).await?;
                (work.thread, work.turn)
            }
        };
        let thread = self.owned_thread(tenant, person, &thread).await?;
        Ok(Located {
            bot: thread.bot().clone(),
            thread: thread.id().clone(),
            turn,
        })
    }

    async fn view(&self, tenant: &TenantId, thread: Thread) -> Result<ThreadView, Error> {
        let next_run_at = match thread.origin() {
            Origin::Routine => {
                let routine = self.get::<Routine>(tenant, thread.id().as_str()).await?;
                routine.and_then(|routine| routine.next)
            }
            Origin::Main | Origin::Owner | Origin::Bot { .. } => None,
        };
        let answer = match thread.last() {
            Some(last) => self.get::<Answer>(tenant, last.turn.as_str()).await?,
            None => None,
        };
        let status = thread.status(&Live {
            next_run_at,
            ..Live::default()
        });
        Ok(ThreadView {
            thread,
            status,
            words: answer.map(|answer| answer.text.chars().take(WORDS_MAX).collect()),
            next_run_at,
        })
    }

    async fn turns_of(
        &self,
        tenant: &TenantId,
        thread: &Thread,
        which: Which,
        limit: u32,
    ) -> Result<Page<TurnView, Which>, Error> {
        let limit = u64::from(limit.clamp(1, PAGE_MAX));
        // The positions have no gaps, so one index serves both directions.
        let end = thread.turns() + 1;
        let (first, until) = match which {
            Which::Newest => (end.saturating_sub(limit).max(1), end),
            Which::Before(before) => {
                let until = before.clamp(1, end);
                (until.saturating_sub(limit).max(1), until)
            }
            Which::After(after) => {
                let first = after.min(end - 1) + 1;
                (first, (first + limit).min(end))
            }
        };
        let next = match which {
            Which::Newest | Which::Before(_) => (first > 1).then_some(Which::Before(first)),
            Which::After(_) => (until < end).then_some(Which::After(until - 1)),
        };
        let mut items = Vec::new();
        if first < until {
            let place = (Turn::THREAD, thread.id().as_str());
            let start = Cursor {
                at: first,
                key: String::new(),
            };
            let count = u32::try_from(until - first).unwrap_or(PAGE_MAX);
            let found = self.places::<Turn>(tenant, place, Some(&start), count);
            for Cursor { key, .. } in found.await? {
                items.push(self.turn(tenant, &key).await?);
            }
        }
        Ok(Page { items, next })
    }

    async fn turn(&self, tenant: &TenantId, key: &str) -> Result<TurnView, Error> {
        let mut cards = Vec::new();
        let of = (TURN, key);
        for Cursor { key, .. } in self.places::<Card>(tenant, of, None, PAGE_MAX).await? {
            cards.push(self.card(tenant, &key).await?);
        }
        let mut questions = Vec::new();
        let found = self.places::<Question>(tenant, of, None, PAGE_MAX).await?;
        for Cursor { key, .. } in found {
            questions.push(QuestionView {
                question: self.need(tenant, &key).await?,
                end: self.get(tenant, &key).await?,
            });
        }
        Ok(TurnView {
            turn: self.need(tenant, key).await?,
            end: self.get(tenant, key).await?,
            answer: self.get(tenant, key).await?,
            reactions: self.get(tenant, key).await?,
            cards,
            questions,
        })
    }

    async fn card(&self, tenant: &TenantId, key: &str) -> Result<CardView, Error> {
        Ok(CardView {
            card: self.need(tenant, key).await?,
            end: self.get(tenant, key).await?,
        })
    }

    async fn needs_you(&self, tenant: &TenantId, bot: &BotId, now: u64) -> Result<bool, Error> {
        if self.has_any(tenant, Find::NeedsYou(bot)).await? {
            return Ok(true);
        }
        let unclear = self.unclear_keys(tenant, bot, now, None, 1).await?;
        let from = Cursor::since(now);
        let place = (UNDELIVERED, bot.as_str());
        let lost = self.places::<Delivery>(tenant, place, Some(&from), 1);
        Ok(!unclear.items.is_empty() || !lost.await?.is_empty())
    }

    async fn unclear_keys(
        &self,
        tenant: &TenantId,
        bot: &BotId,
        now: u64,
        after: Option<&Cursor>,
        limit: u32,
    ) -> Result<Page<Cursor>, Error> {
        let place = (CardEnd::UNCLEAR, bot.as_str());
        let mut keys = self.keys::<CardEnd>(tenant, place, after, limit).await?;
        let oldest = Cursor::since(now.saturating_sub(UNCLEAR_MS)).at;
        let found = keys.items.len();
        keys.items.retain(|it| it.at <= oldest);
        if keys.items.len() < found {
            keys.next = None;
        }
        Ok(keys)
    }

    async fn owned(&self, tenant: &TenantId, person: &PersonId, bot: &BotId) -> Result<(), Error> {
        let profile = self.need::<Profile>(tenant, bot.as_str()).await?;
        if profile.owner == *person {
            Ok(())
        } else {
            Err(Error::NotFound)
        }
    }

    async fn owned_thread(
        &self,
        tenant: &TenantId,
        person: &PersonId,
        thread: &ThreadId,
    ) -> Result<Thread, Error> {
        let thread = self.need::<Thread>(tenant, thread.as_str()).await?;
        self.owned(tenant, person, thread.bot()).await?;
        Ok(thread)
    }

    async fn get<T: Record>(&self, tenant: &TenantId, key: &str) -> Result<Option<T>, Error> {
        let row = load(&*self.store, tenant, key).await?;
        Ok(row.map(|(row, _)| row))
    }

    async fn need<T: Record>(&self, tenant: &TenantId, key: &str) -> Result<T, Error> {
        self.get(tenant, key).await?.ok_or(Error::NotFound)
    }

    async fn has_any(&self, tenant: &TenantId, what: Find<'_>) -> Result<bool, Error> {
        let found = self.places::<Thread>(tenant, what.index(), None, 1).await?;
        Ok(!found.is_empty())
    }

    async fn rows<T: Record>(
        &self,
        tenant: &TenantId,
        keys: Page<Cursor>,
    ) -> Result<Page<T>, Error> {
        let mut items = Vec::new();
        for Cursor { key, .. } in keys.items {
            items.push(self.need(tenant, &key).await?);
        }
        Ok(Page {
            items,
            next: keys.next,
        })
    }

    /// A page of keys. It reads one more to know whether there is another page.
    async fn keys<T: Record>(
        &self,
        tenant: &TenantId,
        place: (&str, &str),
        after: Option<&Cursor>,
        limit: u32,
    ) -> Result<Page<Cursor>, Error> {
        let limit = limit.clamp(1, PAGE_MAX);
        let mut items = self.places::<T>(tenant, place, after, limit + 1).await?;
        let is_full = items.len() > limit as usize;
        items.truncate(limit as usize);
        let next = items.last().filter(|_| is_full).cloned();
        Ok(Page { items, next })
    }

    async fn places<T: Record>(
        &self,
        tenant: &TenantId,
        (index, group): (&str, &str),
        after: Option<&Cursor>,
        limit: u32,
    ) -> Result<Vec<Cursor>, Error> {
        let after = after.map(|it| (it.at, it.key.clone()));
        let found = self
            .store
            .places(tenant, T::AREA, index, group, after.as_ref(), limit);
        let cursors = found.await?.into_iter();
        Ok(cursors.map(|(at, key)| Cursor { at, key }).collect())
    }
}
