//! The messages of one sealed task.

use super::keyring::{Keyring, Refusal, Why};
use crate::executions::Unsealable;
use byok_wire::proof::AgentRef;
use byok_wire::sealed::{Binding, IdentityValue, SealedDirection, Target};
use byok_wire::v9::common::{NonEmpty, UtcMilliseconds};
use byok_wire::v9::lifecycle::SealedSteer;
use byok_wire::v9::offer::{Offer, SealedOffer};
use byok_wire::v9::sealed::{SealedCategory, TaskSealing};
use byok_wire::v9::split::{OpenedSteer, Output};
use byok_wire::v9::{Count, MessageType, Payload};
use std::collections::BTreeMap;
use std::collections::btree_map::Entry;
use std::sync::{Mutex, MutexGuard, PoisonError};

/// The frozen terms under which one task opens and seals. After a restart they come from the stored
/// offer.
#[derive(Debug)]
pub struct SealedTask {
    id: NonEmpty,
    sealing: TaskSealing,
    agent: AgentRef,
    /// The messages that brought the steers that were opened, by the ids of the steers. The Host may
    /// send a steer again in another message.
    steers: Mutex<BTreeMap<String, String>>,
    steering: tokio::sync::Mutex<()>,
}

impl SealedTask {
    pub fn new(id: NonEmpty, offer: &SealedOffer) -> Self {
        let agent = &offer.terms.agent_ref;
        Self {
            id,
            sealing: offer.sealing.clone(),
            agent: AgentRef {
                agent_id: agent.agent_id.as_str().to_owned(),
                profile_revision: agent.profile_revision.as_str().to_owned(),
            },
            steers: Mutex::default(),
            steering: tokio::sync::Mutex::default(),
        }
    }

    pub fn seals_input(&self) -> bool {
        self.sealing.categories.contains(SealedCategory::TaskInput)
    }

    pub fn seals_output(&self) -> bool {
        self.sealing.categories.contains(SealedCategory::TaskOutput)
    }

    /// The turn of one steer. The next one waits until it is dropped.
    pub async fn steers_in_order(&self) -> impl Drop {
        self.steering.lock().await
    }

    /// Lets the Host deliver a steer again that did not reach the runtime. `message` brought it.
    pub fn forget_steer(&self, message: &str) {
        self.steers().retain(|_, by| by != message);
    }

    fn steers(&self) -> MutexGuard<'_, BTreeMap<String, String>> {
        self.steers.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn binding(
        &self,
        keyring: &Keyring,
        family: MessageType,
        direction: SealedDirection,
        identity: Option<(&str, IdentityValue)>,
    ) -> Binding {
        let task = ("taskId", IdentityValue::Text(self.id.clone()));
        let identity = [task].into_iter().chain(identity);
        Binding {
            tenant_id: keyring.custody.tenant.clone(),
            family: family.as_str().to_owned(),
            direction,
            identity: identity
                .map(|(field, value)| (field.to_owned(), value))
                .collect(),
            target: Target::Device(keyring.custody.device.clone()),
            agent_ref: Some(self.agent.clone()),
            categories: self.sealing.categories.as_slice().to_vec(),
        }
    }

    /// A template was sealed once for every run of a routine. It names the routine in place of the
    /// task, and no device.
    fn offer_binding(&self, keyring: &Keyring, offer: &SealedOffer) -> Binding {
        let direction = SealedDirection::ServerToDaemon;
        let binding = self.binding(keyring, MessageType::TaskOffer, direction, None);
        let Some(routine) = &offer.routine_ref else {
            return binding;
        };
        let version = routine.definition_version;
        Binding {
            family: "routine.template".to_owned(),
            identity: BTreeMap::from([
                (
                    "routineId".to_owned(),
                    IdentityValue::Text(routine.routine_id.clone()),
                ),
                ("definitionVersion".to_owned(), number(version)),
            ]),
            target: Target::RoutineTemplate {
                not_after: routine.not_after.clone(),
            },
            ..binding
        }
    }
}

fn number(count: Count) -> IdentityValue {
    IdentityValue::Number(count.get().unsigned_abs())
}

impl Keyring {
    /// The plain offer that a member wrote, once everything that it claims is checked. A task that
    /// seals its output is refused here when its output could not be sealed.
    ///
    /// `now` is the clock of this device. The Host does not check when a template expires.
    pub async fn open_offer(
        &self,
        id: NonEmpty,
        offer: &SealedOffer,
        now: &UtcMilliseconds,
    ) -> Result<(SealedTask, Offer), Refusal> {
        let sealing = &offer.sealing;
        let unsupported = [
            SealedCategory::AgentMessage,
            SealedCategory::MemoryProjection,
        ];
        if unsupported
            .iter()
            .any(|it| sealing.categories.contains(*it))
        {
            return Err(Why::Unsupported.into());
        }
        let expires = offer.routine_ref.as_ref().map(|routine| &routine.not_after);
        // One form for each instant, so the order of the texts is that of the instants.
        if expires.is_some_and(|expires| now.as_str() > expires.as_str()) {
            return Err(Why::Expired.into());
        }
        let task = SealedTask::new(id, offer);
        let plain = if let Some(sealed) = &offer.sealed {
            let binding = task.offer_binding(self, offer);
            self.open(sealing, &binding, sealed, |opened| {
                offer.plain(Some(opened))
            })
            .await?
        } else {
            self.admit(sealing).await?;
            offer.plain(None).map_err(Why::Open)?
        };
        if task.seals_output() {
            // After the open: its chain head can make the key usable.
            self.can_seal(sealing)?;
        }
        Ok((task, plain))
    }

    /// The text of a sealed steer, once. `message` is the id of the message that has it.
    pub async fn open_steer(
        &self,
        task: &SealedTask,
        message: &str,
        steer: &SealedSteer,
    ) -> Result<OpenedSteer, Refusal> {
        if !task.seals_input() {
            return Err(Why::NotSealed.into());
        }
        let steer_id = steer.steer_id.as_str();
        let named = NonEmpty::new(steer_id).expect("a UUID is not empty");
        let binding = task.binding(
            self,
            MessageType::TaskSteer,
            SealedDirection::ServerToDaemon,
            Some(("steerId", IdentityValue::Text(named))),
        );
        let opened = self
            .open(&task.sealing, &binding, &steer.sealed, SealedSteer::plain)
            .await?;
        // Only an opened content proves the id.
        match task.steers().entry(steer_id.to_owned()) {
            Entry::Occupied(_) => return Err(Why::Replayed.into()),
            Entry::Vacant(steer) => steer.insert(message.to_owned()),
        };
        Ok(opened)
    }

    /// A message of the task as it may leave the device. When the task seals its output, the content
    /// comes back sealed; a closed code without content stays as it is, and everything else is an
    /// error. It waits for nothing.
    pub fn protect(&self, task: &SealedTask, payload: Payload) -> Result<Payload, Unsealable> {
        if !task.seals_output() {
            return Ok(payload);
        }
        let split = match payload.into_output() {
            Some(Output::Plain(payload)) => return Ok(payload),
            Some(Output::Split(split)) => split,
            None => return Err(Unsealable::Report),
        };
        let binding = task.binding(
            self,
            split.message_type(),
            SealedDirection::DaemonToServer,
            split.identity.clone(),
        );
        let sealed = self.seal(&task.sealing, &binding, &split.content)?;
        split.finish(&sealed).map_err(|_| Unsealable::Report)
    }
}
