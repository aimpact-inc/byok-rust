//! `POST /byok/messages`: what an installation reports.
//!
//! Every entry gets its own outcome. The client sends a batch again when it lost the answer. The
//! kernel recognizes a repeated report or refuses it, and neither changes anything.

use super::answer::{Answer, Stop, internal, json, read, refuse};
use super::events::{ingress, offer_id};
use super::live::Step;
use super::{App, secret};
use crate::runs::messages::NotPublished;
use crate::runs::{ApprovalError, ApprovalVerdict, NotKept};
use byok_kernel::approval;
use byok_kernel::attempt::{Attempt, Command, Decision, Refusal, Report};
use byok_kernel::run;
use byok_kernel::{ApprovalId, AttemptId, Digest, Executor};
use byok_store::Applied;
use byok_store::devices::Device;
use byok_store::runs::RunError;
use byok_wire::v10::common::{AgentRef, ClaimedExecutor, Uuid};
use byok_wire::v10::conn::Hello;
use byok_wire::v10::http::{
    Body, Entry, MessageOutcome, MessagesSendRequest, MessagesSendResponse, RefusalReason,
    SendOutcome,
};
use byok_wire::v10::lifecycle::{ApprovalDecision, Decline};
use byok_wire::v10::offer::ExecutionTarget;
use byok_wire::v10::terminal::{Cancelled, Complete, Fail};
use byok_wire::v10::{Count, DecodeError, Envelope, List, MessageType, Payload, VERSION};
use http::request::Parts;
use http::{Response, StatusCode};
use serde_json::value::RawValue;
use std::collections::BTreeMap;

/// The limit of the TypeScript server, which its client splits batches for.
const BATCH_BODY: usize = 2 * 1024 * 1024;

/// Why an entry was not applied.
enum Unapplied {
    Rejected(RefusalReason),
    Stopped(Stop),
}

impl From<RefusalReason> for Unapplied {
    fn from(reason: RefusalReason) -> Self {
        Self::Rejected(reason)
    }
}

impl From<Stop> for Unapplied {
    fn from(stop: Stop) -> Self {
        Self::Stopped(stop)
    }
}

/// `not_permitted` is the answer for everything that would tell a device about work which is not
/// its own.
impl From<Refusal> for Unapplied {
    fn from(refusal: Refusal) -> Self {
        Self::Rejected(match refusal {
            Refusal::WrongInstallation | Refusal::ExecutorMismatch | Refusal::NotClaimed => {
                RefusalReason::NotPermitted
            }
            Refusal::AlreadyClaimed | Refusal::Cancelled | Refusal::AlreadySettled => {
                RefusalReason::StateConflict
            }
        })
    }
}

impl From<RunError> for Unapplied {
    fn from(error: RunError) -> Self {
        match error {
            RunError::NotFound => Self::Rejected(RefusalReason::NotPermitted),
            RunError::Refused(run::Refusal::Attempt(refusal)) => refusal.into(),
            // No report causes these.
            RunError::Refused(
                run::Refusal::Ended | run::Refusal::AttemptMissing | run::Refusal::WaitTooLong,
            )
            | RunError::IdReused
            | RunError::Store(_) => Self::Stopped(internal(error)),
            RunError::JoinRefused(never) => match never {},
        }
    }
}

impl From<NotKept> for Unapplied {
    fn from(error: NotKept) -> Self {
        match error {
            NotKept::Refused(refusal) => refusal.into(),
            NotKept::IdReused => Self::Rejected(RefusalReason::StateConflict),
            NotKept::TooMuch => Self::Rejected(RefusalReason::LimitExceeded),
            // Also for a blob that another device made.
            NotKept::Blob(_) => Self::Rejected(RefusalReason::NotPermitted),
            NotKept::Store(error) => Self::Stopped(internal(error)),
        }
    }
}

impl From<ApprovalError> for Unapplied {
    fn from(error: ApprovalError) -> Self {
        match error {
            ApprovalError::NotFound => Self::Rejected(RefusalReason::NotPermitted),
            ApprovalError::InvalidId(_) => Self::Rejected(RefusalReason::PayloadInvalid),
            ApprovalError::Refused(refusal) => Self::Rejected(match refusal {
                approval::Refusal::AttemptNotRunning
                | approval::Refusal::AttemptClosed
                | approval::Refusal::AttemptNotClosing
                | approval::Refusal::AlreadyWaiting
                | approval::Refusal::NotWaiting
                | approval::Refusal::Conflict
                | approval::Refusal::Closed => RefusalReason::StateConflict,
            }),
            ApprovalError::Store(error) => Self::Stopped(internal(error)),
        }
    }
}

/// A report about an attempt, before it is compared with what was offered.
struct Reported<'a> {
    agent: Option<&'a AgentRef>,
    executor: Option<&'a ClaimedExecutor>,
    /// Of an interrupted device.
    offer_id: Option<&'a Uuid>,
    command: Command,
    /// Has the digest that the command names.
    content: Option<&'a str>,
}

impl App {
    pub(super) async fn messages<B: http_body::Body>(
        &self,
        parts: &Parts,
        body: B,
    ) -> Result<Response<Answer>, Stop> {
        let device = self.authenticate(parts).await?;
        let batch = MessagesSendRequest::decode(&read(body, BATCH_BODY).await?)
            .map_err(|_| refuse(StatusCode::BAD_REQUEST, "invalid message batch"))?;
        let mut outcomes = Vec::new();
        let mut accepted = 0;
        let mut greeted = false;
        for entry in batch.messages() {
            let members = members(entry)?;
            let (outcome, reason) = match self.receive(&device, entry, &members).await {
                Ok(Received::Hello) => {
                    greeted = true;
                    (SendOutcome::Accepted, None)
                }
                Ok(Received::Progress | Received::Report(Applied::Committed)) => {
                    (SendOutcome::Accepted, None)
                }
                Ok(Received::Report(Applied::Replayed)) => (SendOutcome::Duplicate, None),
                Err(Unapplied::Rejected(reason)) => (SendOutcome::Rejected, Some(reason)),
                // The client sends the whole batch again.
                Err(Unapplied::Stopped(stop)) => return Err(stop),
            };
            accepted += i64::from(reason.is_none());
            let id = text(&members, "id").ok_or_else(|| internal("a checked entry has no id"))?;
            outcomes.push(MessageOutcome {
                id: Uuid::new(id).map_err(internal)?,
                outcome,
                reason,
            });
        }
        let rejected = batch.messages().len() as i64 - accepted;
        let body = MessagesSendResponse {
            accepted: Count::new(accepted).map_err(internal)?,
            rejected: Some(Count::new(rejected).map_err(internal)?),
            ingress: greeted.then(ingress).transpose()?,
            outcomes: List::new(outcomes).map_err(internal)?,
        };
        Ok(json(StatusCode::OK, body.encode()))
    }

    async fn receive(
        &self,
        device: &Device,
        entry: &Entry,
        members: &Members<'_>,
    ) -> Result<Received, Unapplied> {
        let envelope = Envelope::decode(entry.text()).map_err(|error| {
            let known = |name: &str| MessageType::ALL.iter().any(|kind| kind.as_str() == name);
            if matches!(error, DecodeError::Version(_)) {
                RefusalReason::ProtocolVersionUnsupported
            } else if text(members, "type").is_some_and(|name| !known(&name)) {
                RefusalReason::TypeUnsupported
            } else {
                RefusalReason::PayloadInvalid
            }
        })?;
        let payload = envelope
            .typed()
            .map_err(|_| RefusalReason::PayloadInvalid)?;
        let reported = match &payload {
            Payload::ConnHello(hello) => {
                greet(device, hello)?;
                let (tenant, by) = (&device.tenant, &device.installation);
                let kept = self.runs.greet(tenant, by, &hello.capabilities);
                kept.await.map_err(internal)?;
                return Ok(Received::Hello);
            }
            Payload::TaskStarted(_) => {
                let by = device.installation.clone();
                let attempt = self.own(device, &envelope).await?;
                let command = Command::Start { by };
                return Ok(self.apply(device, &attempt, command, &payload).await?);
            }
            Payload::TaskProgress(progress) => {
                let attempt = self.own(device, &envelope).await?;
                attempt.admits_output(&device.installation)?;
                if let Some(run) = attempt.run() {
                    let step = Step {
                        attempt: attempt.id().clone(),
                        progress: (**progress).clone(),
                    };
                    let size = envelope.payload().len();
                    self.live.step(&device.tenant, run, step, size);
                }
                return Ok(Received::Progress);
            }
            Payload::TaskArtifact(artifact) => {
                let attempt = self.own(device, &envelope).await?;
                let (tenant, by, id) = (&device.tenant, &device.installation, envelope.id());
                let kept = self.runs.keep(tenant, &attempt, by, id, artifact).await;
                return Ok(Received::Report(kept?));
            }
            Payload::TaskClaim(claim) => Reported {
                agent: claim.agent_ref.as_ref(),
                executor: Some(&claim.executor),
                offer_id: None,
                command: Command::Claim {
                    by: device.installation.clone(),
                    executor: executor(&claim.executor)?,
                },
                content: None,
            },
            Payload::TaskDecline(decline) => declined(device, decline),
            Payload::TaskComplete(complete) => completed(device, complete, envelope.payload())?,
            Payload::TaskFail(fail) => failed(device, fail)?,
            Payload::TaskCancelled(cancelled) => stopped(device, cancelled)?,
            Payload::TaskAwaitApproval(ask) => {
                let attempt = self.own(device, &envelope).await?;
                let now = self.environment.now();
                let applied = self
                    .runs
                    .await_approval(&device.tenant, attempt.id(), ask, now)
                    .await?;
                if applied == Applied::Committed
                    && let Some(run) = attempt.run()
                {
                    self.live.changed(&device.tenant, run);
                }
                return Ok(Received::Report(applied));
            }
            Payload::TaskApprovalResolved(resolved) => {
                let attempt = self.own(device, &envelope).await?;
                let approval_id = ApprovalId::new(resolved.approval_id.as_str())
                    .map_err(|_| RefusalReason::PayloadInvalid)?;
                let verdict = match resolved.decision {
                    ApprovalDecision::Approve => ApprovalVerdict::Approve,
                    ApprovalDecision::Reject => ApprovalVerdict::Reject { reason: None },
                };
                let now = self.environment.now();
                let applied = self
                    .runs
                    .resolve_approval_local(&device.tenant, attempt.id(), approval_id, verdict, now)
                    .await?;
                if applied == Applied::Committed
                    && let Some(run) = attempt.run()
                {
                    self.live.changed(&device.tenant, run);
                }
                return Ok(Received::Report(applied));
            }
            Payload::AgentMessagePublish(message) => {
                let byok_wire::v10::agent::MessagePublish::Plain(payload) = &**message else {
                    return Err(RefusalReason::Unsupported.into());
                };
                let attempt = self.own(device, &envelope).await?;
                let applied = self
                    .runs
                    .publish(&device.tenant, &attempt, payload, self.environment.now())
                    .await
                    .map_err(|error| match error {
                        NotPublished::Conflict => Unapplied::Rejected(RefusalReason::StateConflict),
                        NotPublished::NotPermitted => {
                            Unapplied::Rejected(RefusalReason::NotPermitted)
                        }
                        NotPublished::TooLarge => Unapplied::Rejected(RefusalReason::LimitExceeded),
                        NotPublished::Invalid => Unapplied::Rejected(RefusalReason::PayloadInvalid),
                        NotPublished::Store(error) => Unapplied::Stopped(internal(error)),
                    })?;
                return Ok(Received::Report(applied));
            }
            // Nothing decides yet who may send these. The client stops sending a type that got
            // this answer, and keeps its work.
            Payload::TaskSteerRefused(_)
            | Payload::AgentEgressReliable(_)
            | Payload::AgentMessageDraft(_)
            | Payload::AgentContentReceipt(_) => return Err(RefusalReason::TypeUnsupported.into()),
            // Only the coordinator sends these.
            Payload::TaskOffer(_)
            | Payload::AgentEgressAck(_)
            | Payload::AgentMessageDisposition(_)
            | Payload::AgentContentRead(_)
            | Payload::AgentHomeProjection(_)
            | Payload::AgentInputPreparation(_)
            | Payload::ProviderProvisioningAvailable(_)
            | Payload::AgentMemoryIntentAvailable(_)
            | Payload::TaskApprove(_)
            | Payload::TaskReject(_)
            | Payload::TaskCancel(_)
            | Payload::TaskSteer(_)
            | Payload::E2eeKeyPackageAvailable(_) => {
                return Err(RefusalReason::Unsupported.into());
            }
        };
        if let Payload::TaskClaim(claim) = &payload
            && claim.device_id != device.installation.as_str()
        {
            return Err(RefusalReason::NotPermitted.into());
        }
        let attempt = self.own(device, &envelope).await?;
        self.report(device, &attempt, reported, &payload).await
    }

    /// The attempt that a message is about.
    async fn own(&self, device: &Device, envelope: &Envelope) -> Result<Attempt, Unapplied> {
        let id = AttemptId::new(envelope.task_id().unwrap_or_default())
            .map_err(|_| RefusalReason::PayloadInvalid)?;
        let attempt = self.runs.store.load(&device.tenant, &id).await;
        let attempt = attempt.map_err(internal)?.map(|attempt| attempt.value);
        let attempt = attempt.filter(|attempt| *attempt.installation() == device.installation);
        Ok(attempt.ok_or(RefusalReason::NotPermitted)?)
    }

    async fn apply(
        &self,
        device: &Device,
        attempt: &Attempt,
        command: Command,
        said: &Payload,
    ) -> Result<Received, RunError> {
        let now = self.environment.now();
        let applied = self
            .runs
            .report(&device.tenant, attempt.id(), command, Some(said), now)
            .await?;
        if let Some(run) = attempt.run() {
            self.live.changed(&device.tenant, run);
        }
        if applied == Applied::Committed {
            // The report is stored, so nothing here may refuse it.
            match self.runs.unkept(&device.tenant, attempt, said).await {
                Ok(unkept) => {
                    for blob in unkept {
                        self.environment.failed(&blob.into());
                    }
                }
                Err(error) => self.environment.failed(&error.into()),
            }
        }
        Ok(Received::Report(applied))
    }

    async fn report(
        &self,
        device: &Device,
        attempt: &Attempt,
        reported: Reported<'_>,
        said: &Payload,
    ) -> Result<Received, Unapplied> {
        let offer = self.runs.offer(&device.tenant, attempt.id()).await;
        let Some(offer) = offer.map_err(internal)? else {
            // The run ended long ago, and what this would be compared with is forgotten.
            return match attempt.decide(reported.command)? {
                Decision::Replay => Ok(Received::Report(Applied::Replayed)),
                Decision::Commit { .. } => Err(RefusalReason::StateConflict.into()),
            };
        };
        let terms = offer.terms();
        let admitted = match (&terms.target, reported.executor) {
            (ExecutionTarget::Harness(target), Some(executor)) => target.harness_id == executor.id,
            (ExecutionTarget::Auto, _) | (ExecutionTarget::Harness(_), None) => true,
        };
        // Another Agent, or another revision of it, cannot speak for this work.
        let same_agent = reported.agent == Some(&terms.agent_ref);
        let same_offer = reported
            .offer_id
            .is_none_or(|id| id.as_str() == offer_id(device, attempt.id()));
        if !(admitted && same_agent && same_offer) {
            return Err(RefusalReason::NotPermitted.into());
        }
        if let Some(content) = reported.content {
            if !self
                .runs
                .accepts_completion(&device.tenant, attempt.id(), &offer, Some(said))
                .await
                .map_err(internal)?
            {
                return Err(RefusalReason::StateConflict.into());
            }
            // A refused report must not leave its content behind.
            attempt.decide(reported.command.clone())?;
            self.results
                .keep(&device.tenant, attempt.id(), &digest(content)?, content)
                .await
                .map_err(Stop::from)?;
        }
        Ok(self.apply(device, attempt, reported.command, said).await?)
    }
}

enum Received {
    Hello,
    Progress,
    Report(Applied),
}

type Members<'a> = BTreeMap<String, &'a RawValue>;

/// The batch was checked, so this reads every entry.
fn members(entry: &Entry) -> Result<Members<'_>, Stop> {
    serde_json::from_str(entry.text()).map_err(internal)
}

fn text(members: &Members<'_>, name: &str) -> Option<String> {
    serde_json::from_str(members.get(name)?.get()).ok()
}

fn greet(device: &Device, hello: &Hello) -> Result<(), Unapplied> {
    if hello.device_id != device.installation.as_str() || hello.product_id != device.product {
        return Err(RefusalReason::NotPermitted.into());
    }
    let speaks = |version: i64| u64::try_from(version) == Ok(VERSION);
    if !hello.protocol_versions.iter().any(|v| speaks(v.get())) {
        return Err(RefusalReason::ProtocolVersionUnsupported.into());
    }
    Ok(())
}

fn executor(claimed: &ClaimedExecutor) -> Result<Executor, Unapplied> {
    Executor::new(claimed.id.as_str()).map_err(|_| RefusalReason::PayloadInvalid.into())
}

fn digest(content: &str) -> Result<Digest, Stop> {
    Digest::new(secret::content_hash(content)).map_err(internal)
}

fn settle<'a>(
    device: &Device,
    agent: Option<&'a AgentRef>,
    claimed: Option<&'a ClaimedExecutor>,
    report: Report,
) -> Result<Reported<'a>, Unapplied> {
    Ok(Reported {
        agent,
        executor: claimed,
        offer_id: None,
        command: Command::Settle {
            by: device.installation.clone(),
            executor: claimed.map(executor).transpose()?,
            report,
        },
        content: None,
    })
}

/// Stands for a reason that only the holder of the key can read.
const SEALED: &str = "sealed";

fn declined<'a>(device: &Device, decline: &'a Decline) -> Reported<'a> {
    let (reason, details) = match decline {
        Decline::Plain(plain) => (plain.reason.as_str(), &plain.details),
        Decline::Sealed(sealed) => (SEALED, &sealed.details),
    };
    Reported {
        agent: details.agent_ref.as_ref(),
        executor: None,
        offer_id: None,
        command: Command::Settle {
            by: device.installation.clone(),
            executor: None,
            report: Report::Declined {
                reason: reason.to_owned(),
                retryable: details.retryable.unwrap_or(false),
            },
        },
        content: None,
    }
}

fn completed<'a>(
    device: &Device,
    complete: &'a Complete,
    payload: &'a str,
) -> Result<Reported<'a>, Unapplied> {
    let (evidence, executor) = match complete {
        Complete::Plain(plain) => (&plain.evidence, &plain.executor),
        Complete::Sealed(sealed) => (&sealed.evidence, &sealed.executor),
    };
    let result = digest(payload)?;
    let report = Report::Completed { result };
    let reported = settle(device, evidence.agent_ref.as_ref(), Some(executor), report)?;
    Ok(Reported {
        content: Some(payload),
        ..reported
    })
}

fn failed<'a>(device: &Device, fail: &'a Fail) -> Result<Reported<'a>, Unapplied> {
    let (reason, retryable, recovery, executor, evidence) = match fail {
        Fail::Plain(plain) => (
            plain.reason.as_str(),
            plain.retryable,
            &plain.recovery,
            &plain.executor,
            &plain.evidence,
        ),
        Fail::Sealed(sealed) => (
            SEALED,
            sealed.retryable,
            &sealed.recovery,
            &sealed.executor,
            &sealed.evidence,
        ),
    };
    let report = if recovery.is_some() {
        Report::Interrupted
    } else {
        Report::Failed {
            reason: reason.to_owned(),
            retryable: retryable.unwrap_or(true),
        }
    };
    let reported = settle(
        device,
        evidence.agent_ref.as_ref(),
        executor.as_ref(),
        report,
    )?;
    Ok(Reported {
        offer_id: recovery.as_ref().map(|recovery| &recovery.offer_id),
        ..reported
    })
}

fn stopped<'a>(device: &Device, cancelled: &'a Cancelled) -> Result<Reported<'a>, Unapplied> {
    let (evidence, executor) = match cancelled {
        Cancelled::Plain(plain) => (&plain.evidence, &plain.executor),
        Cancelled::Sealed(sealed) => (&sealed.evidence, &sealed.executor),
    };
    settle(
        device,
        evidence.agent_ref.as_ref(),
        executor.as_ref(),
        Report::Cancelled,
    )
}
