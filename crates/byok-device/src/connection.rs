//! The requests of a [`mailbox`](crate::mailbox) over HTTP, in the name of an [`Identity`].
//!
//! What an answer means, for every request:
//!
//! | Answer | Meaning |
//! | --- | --- |
//! | 401 | One try with a new token. The renewal finds out about a revocation. |
//! | 409 `cursor_too_old` with `recoverableFrom` | [`Halt::CursorTooOld`] |
//! | 409 `storage_entitlement_missing`, 3xx, 408, 425, 429, every 5xx but 500, none in time | [`Lost::Unavailable`], with the `Retry-After` of the Host |
//! | Any other, or a success that cannot be read | [`Lost::Refused`] |
//!
//! The Host takes a hello alone. A 400 then means that it does not read this wire version, and that
//! ends the connection. A 404 does not: a Host that is being deployed answers with it too.

use crate::blobs::Blobs;
use crate::http::{Answer, Ask, Client, HttpError, Request};
use crate::identity::{Identity, IdentityError, Installation, StoredPairing};
use crate::mailbox::{Halt, Lost, Transport};
use crate::preparations::{INPUT_PREPARATION_CAPABILITY, PreparationReceipts};
use crate::profiles::Profiles;
use crate::runtimes::Scan;
use crate::skills::SKILL_SELECTION_CAPABILITY;
use crate::tasks::{CAPABILITIES, SEALED_CAPABILITY};
use crate::toolsets::{TASK_CONTEXT_CAPABILITY, Toolsets};
use async_trait::async_trait;
use base16ct::lower::encode_string as hex;
use byok_store::ProfileStore;
use byok_wire::v9::common::{ClientVersion, ConfiguredToolsets};
use byok_wire::v9::conn::{HarnessInfo, Hello, Inventory, ProtocolVersion, UnavailableHarness};
use byok_wire::v9::http::{
    ActivityIngress, Body, Entry, EventsPollQuery, EventsPollResponse, MessagesSendRequest,
    MessagesSendResponse, RefusalReason, SendOutcome,
};
use byok_wire::v9::{
    Count, Envelope, Header, List, Payload, PayloadError, SafeInteger, VERSION, date_time,
};
use serde::Deserialize;
use sha2::{Digest as _, Sha256};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use std::{fs, io};
use tokio::sync::watch;
use uuid::Uuid;

const CAPABILITIES_OF_HOST: &str = "/byok/capabilities";
const EVENTS: &str = "/byok/events";
const MESSAGES: &str = "/byok/messages";

/// The hello waits for it, and can do without.
const DECLARATION_DEADLINE: Duration = Duration::from_secs(5);
const HELLO_DEADLINE: Duration = Duration::from_secs(30);
/// The Host holds a poll for 50 seconds. The rest is for a full batch or page on a slow line: one
/// that needs longer would be repeated for ever.
const DEADLINE: Duration = Duration::from_secs(120);
/// No rule limits an instruction, and a page that is too long would never come through. So this is
/// far above any real page, and only stops a server that does not end.
const MOST_PAGE_BYTES: usize = 64 * 1024 * 1024;
/// The outcomes of a full batch need less than 64 KiB.
const MOST_OUTCOME_BYTES: usize = 256 * 1024;

/// Far more than all the names that there are.
const MOST_DECLARATION_BYTES: usize = 64 * 1024;

const MAILBOX: &str = "mailbox-";
const JOURNAL: &str = "journal-";
const PROFILES: &str = "profiles-";
const MEMBERS: &str = "members-";
const DATABASE: &str = ".sqlite";

/// What this device can do, as every hello says it. A hello leaves out the tools of the product
/// when the Host does not declare them, see [`Introduction::with_toolsets`].
#[derive(Clone, Debug)]
pub struct Introduction {
    /// Without [`SEALED_CAPABILITY`], which comes and goes with the membership of the device.
    pub capabilities: List<String, 0, 63>,
    pub client_version: Option<ClientVersion>,
    pub harnesses: Inventory<HarnessInfo>,
    pub runtime_unavailable: Option<Inventory<UnavailableHarness>>,
    pub configured_toolsets: Option<ConfiguredToolsets>,
}

impl Introduction {
    /// A device that takes [`Tasks`](crate::tasks::Tasks) for the agents of `scan`. The error means
    /// that it has more than 64 of them, or one twice.
    pub fn of_tasks(client_version: &str, scan: Scan) -> Result<Self, PayloadError> {
        Ok(Self {
            capabilities: List::new(CAPABILITIES.map(str::to_owned).to_vec())?,
            client_version: ClientVersion::new(client_version).ok(),
            harnesses: Inventory::new(scan.usable)?,
            runtime_unavailable: Some(Inventory::new(scan.unavailable)?),
            configured_toolsets: None,
        })
    }
}

/// Removes the databases of a pairing that has ended, because they may hold results of the user and
/// nobody takes them any more. Call it after [`forget`](crate::identity::forget) or
/// after another pairing took its place, and never before: a pairing without its journal would do
/// again what the Host delivers again.
///
/// It touches no other file, because another key store may have a pairing of the same root. Call it
/// while this process has the lock of the root.
pub fn remove_files(root: &Path, ended: &StoredPairing) -> io::Result<()> {
    let ours = files(ended);
    for (path, database) in databases(root)? {
        if ours.contains(&database) {
            fs::remove_file(path)?;
        }
    }
    Ok(())
}

/// The names of the mailbox, of the journal, of the profiles and of the member record of a pairing.
pub fn files(pairing: &StoredPairing) -> [String; 4] {
    [MAILBOX, JOURNAL, PROFILES, MEMBERS]
        .map(|kind| file(kind, &pairing.origin, &pairing.installation))
}

/// Whether the root has such a file of any pairing.
pub fn has_files(root: &Path) -> io::Result<bool> {
    Ok(!databases(root)?.is_empty())
}

/// The files of the root that belong to such a database, with its name.
fn databases(root: &Path) -> io::Result<Vec<(PathBuf, String)>> {
    let mut found = Vec::new();
    for entry in fs::read_dir(root)? {
        let entry = entry?;
        if let Some(database) = entry.file_name().to_str().and_then(database) {
            found.push((entry.path(), database.to_owned()));
        }
    }
    Ok(found)
}

fn file(kind: &str, origin: &str, installation: &Installation) -> String {
    let Installation {
        tenant_id,
        device_id,
    } = installation;
    let name = serde_json::json!([origin, tenant_id.as_str(), device_id.as_str()]);
    let digest = Sha256::digest(name.to_string());
    format!("{kind}{}{DATABASE}", hex(&digest[..16]))
}

impl Introduction {
    /// The Host sends a task that needs a toolset only to a device that names it. The hello has the
    /// capability only when the Host declares it too, because host toolsets need a service there.
    pub fn with_toolsets(self, toolsets: &Toolsets) -> Result<Self, PayloadError> {
        let mut capabilities = self.capabilities.to_vec();
        if toolsets.has_host_toolsets()
            && !capabilities
                .iter()
                .any(|cap| cap == TASK_CONTEXT_CAPABILITY)
        {
            capabilities.push(TASK_CONTEXT_CAPABILITY.to_owned());
        }
        Ok(Self {
            capabilities: List::new(capabilities)?,
            configured_toolsets: Some(ConfiguredToolsets::new(toolsets.all_id_vec())?),
            ..self
        })
    }

    /// Announces that this device can resolve `requiredSkills` offers from its local skill library.
    pub fn with_skills(self) -> Result<Self, PayloadError> {
        let mut capabilities = self.capabilities.to_vec();
        if !capabilities
            .iter()
            .any(|cap| cap == SKILL_SELECTION_CAPABILITY)
        {
            capabilities.push(SKILL_SELECTION_CAPABILITY.to_owned());
        }
        Ok(Self {
            capabilities: List::new(capabilities)?,
            ..self
        })
    }

    /// Announces that this device handles `agent.input.preparation` and prepared offers (`ADR-0015`).
    pub fn with_input_preparation(self) -> Result<Self, PayloadError> {
        let mut capabilities = self.capabilities.to_vec();
        if !capabilities
            .iter()
            .any(|cap| cap == INPUT_PREPARATION_CAPABILITY)
        {
            capabilities.push(INPUT_PREPARATION_CAPABILITY.to_owned());
        }
        Ok(Self {
            capabilities: List::new(capabilities)?,
            ..self
        })
    }
}

/// Asks in the name of one installation, and of no later one of the same identity.
#[derive(Clone, Debug)]
pub(crate) struct Session {
    identity: Arc<Identity>,
    installation: Installation,
}

impl Session {
    pub fn client(&self) -> &Client {
        self.identity.client()
    }

    pub fn identity(&self) -> &Identity {
        &self.identity
    }

    pub fn installation(&self) -> &Installation {
        &self.installation
    }

    /// Any answer but a 401.
    pub(crate) async fn ask(&self, request: Request<'_>) -> Result<Answer, Lost> {
        for _ in 0..2 {
            let token = self.identity.access_token().await.map_err(no_token)?;
            // Asked after the token, so the token is one of this installation.
            if self.identity.installation().as_ref() != Some(&self.installation) {
                let why = "another pairing took the place of this installation";
                return Err(Lost::Halt(Halt::Identity(why.to_owned())));
            }
            let request = Request {
                token: Some(&token),
                ..request
            };
            let answer = self.identity.client().send(&request).await;
            let answer = answer.map_err(|error| match error {
                HttpError::Answer(_) => Lost::Refused(error.to_string()),
                HttpError::Network(_) | HttpError::ServerUrl(_) => unavailable(error, None),
            })?;
            if answer.status != 401 {
                return Ok(answer);
            }
            self.identity.reject_token(&token);
        }
        // The Host has just issued it, so something between here and the Host may have answered.
        Err(unavailable("the Host does not take its own token", None))
    }
}

/// Speaks for one installation. A later pairing of the same identity needs a new value, because
/// the cursor and the messages of the mailbox belong to the old one.
#[derive(Debug)]
pub struct HttpTransport {
    session: Session,
    introduction: watch::Sender<Introduction>,
    /// Has seen what the last hello said.
    introduced: Mutex<watch::Receiver<Introduction>>,
    ingress: watch::Sender<Option<ActivityIngress>>,
    /// Whether this device is a member that opens sealed content.
    is_member: AtomicBool,
}

impl HttpTransport {
    pub fn new(identity: Arc<Identity>, introduction: Introduction) -> Result<Self, IdentityError> {
        let installation = identity.installation().ok_or(IdentityError::Unpaired)?;
        let (introduction, introduced) = watch::channel(introduction);
        Ok(Self {
            session: Session {
                identity,
                installation,
            },
            introduction,
            introduced: Mutex::new(introduced),
            ingress: watch::Sender::default(),
            is_member: AtomicBool::new(false),
        })
    }

    /// Says something else in every later hello. A running session ends, so that a new one begins
    /// with it.
    pub fn introduce(&self, introduction: Introduction) {
        self.introduction.send_replace(introduction);
    }

    /// Adds [`SEALED_CAPABILITY`] to the introduction, or takes it back.
    pub(crate) fn announce_sealed(&self, is_member: bool) {
        self.is_member.store(is_member, Ordering::SeqCst);
        self.introduction.send_modify(|_| {});
    }

    pub(crate) fn session(&self) -> Session {
        self.session.clone()
    }

    /// What the messages of the tasks say about this installation, and what the Host asks of them.
    pub fn speaker(&self) -> Speaker {
        Speaker {
            device_id: self.session.installation.device_id.as_str().to_owned(),
            client_version: self.introduction.borrow().client_version.clone(),
            ingress: self.ingress.subscribe(),
        }
    }

    /// The contents that the messages of this installation name.
    pub fn blobs(&self) -> Blobs {
        Blobs::new(self.session.clone())
    }

    /// The profiles that this installation gets. `store` is the one of [`Self::profiles_file`].
    pub fn profiles(&self, store: Arc<dyn ProfileStore>) -> Profiles {
        Profiles::new(store, Arc::new(self.session.clone()))
    }

    /// The HTTP client for `agent.input.preparation` completion uploads and readbacks.
    pub fn preparation_receipts(&self) -> Arc<dyn PreparationReceipts> {
        Arc::new(self.session.clone())
    }

    fn introduced(&self) -> MutexGuard<'_, watch::Receiver<Introduction>> {
        self.introduced
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    fn advertise(&self, ingress: &ActivityIngress) {
        self.ingress.send_if_modified(|known| {
            let is_new = known.as_ref() != Some(ingress);
            *known = Some(ingress.clone());
            is_new
        });
    }

    /// The name of the file for the mailbox. Every installation has its own: after a new pairing the
    /// Host counts its messages from the start, and refuses the cursor of the old installation for
    /// ever.
    pub fn mailbox_file(&self) -> String {
        self.file(MAILBOX)
    }

    /// The name of the file for the journal of the executions. No other Host may get their reports.
    pub fn journal_file(&self) -> String {
        self.file(JOURNAL)
    }

    /// The name of the file for the [`Self::profiles`]. Another Host counts their revisions anew.
    pub fn profiles_file(&self) -> String {
        self.file(PROFILES)
    }

    /// The name of the file for the record of the [`Custody`](crate::sealed::Custody).
    pub fn members_file(&self) -> String {
        self.file(MEMBERS)
    }

    fn file(&self, kind: &str) -> String {
        file(
            kind,
            &self.session.client().origin(),
            &self.session.installation,
        )
    }

    /// Whether the Host says that it has this. No answer, or one that cannot be read, is a no until
    /// the next connection. Anybody may ask, so there is no token.
    async fn declares(&self, capability: &str) -> bool {
        #[derive(Deserialize)]
        struct Declaration {
            schema: String,
            capabilities: Vec<String>,
        }

        let request = Request {
            path: CAPABILITIES_OF_HOST,
            token: None,
            ask: Ask::Get,
            deadline: DECLARATION_DEADLINE,
            idempotency_key: None,
            max_answer_bytes: MOST_DECLARATION_BYTES,
        };
        let Ok(answer) = self.session.client().send(&request).await else {
            return false;
        };
        let declaration = serde_json::from_str::<Declaration>(&answer.body);
        answer.status == 200
            && declaration.is_ok_and(|it| {
                it.schema == "byok-capabilities-v1"
                    && it.capabilities.iter().any(|name| name == capability)
            })
    }

    async fn hello(&self, cursor: Count) -> Hello {
        let Introduction {
            mut capabilities,
            client_version,
            harnesses,
            runtime_unavailable,
            configured_toolsets,
        } = self.introduced().borrow_and_update().clone();
        let is_ours = |name: &String| name == TASK_CONTEXT_CAPABILITY;
        if capabilities.iter().any(is_ours) && !self.declares(TASK_CONTEXT_CAPABILITY).await {
            let others = capabilities.iter().filter(|name| !is_ours(name)).cloned();
            let Ok(others) = List::new(others.collect()) else {
                unreachable!("a shorter list is not too long")
            };
            capabilities = others;
        }
        let mut capabilities = capabilities.to_vec();
        if self.is_member.load(Ordering::SeqCst) {
            capabilities.push(SEALED_CAPABILITY.to_owned());
        }
        let version = ProtocolVersion::new(VERSION as i64).and_then(|version| {
            let versions = List::new(vec![version])?;
            let capabilities = List::new(capabilities)?;
            Ok((versions, capabilities, SafeInteger::new(cursor.get())?))
        });
        let Ok((protocol_versions, capabilities, cursor)) = version else {
            unreachable!("the numbers are small enough, and the list has room for one more")
        };
        Hello {
            protocol_versions,
            capabilities,
            device_id: self.session.installation.device_id.as_str().to_owned(),
            product_id: self.session.identity.product_id().to_owned(),
            client_version,
            harnesses,
            runtime_unavailable,
            configured_toolsets,
            cursor: Some(cursor),
        }
    }
}

#[async_trait]
impl Transport for HttpTransport {
    async fn connect(&self, cursor: Count) -> Result<(), Lost> {
        let id = Uuid::new_v4().to_string();
        let hello = frame(id.clone(), None, &Payload::from(self.hello(cursor).await));
        let answer = self
            .session
            .ask(Request {
                path: MESSAGES,
                token: None,
                ask: Ask::Post(&batch(&hello).encode()),
                deadline: HELLO_DEADLINE,
                idempotency_key: None,
                max_answer_bytes: MOST_OUTCOME_BYTES,
            })
            .await?;
        let status = answer.status;
        let text = match success(MESSAGES, answer) {
            Err(Lost::Refused(why)) if status == 400 => {
                return Err(Lost::Halt(Halt::HelloRefused(why)));
            }
            answer => answer?,
        };
        let response: MessagesSendResponse = read(MESSAGES, &text)?;
        let outcome = match &*response.outcomes {
            [outcome] if outcome.id.as_str() == id => outcome,
            _ => {
                let why = "the answer of the Host does not fit the hello";
                return Err(Lost::Refused(why.to_owned()));
            }
        };
        match outcome.outcome {
            SendOutcome::Accepted | SendOutcome::Duplicate => {
                let Some(ingress) = &response.ingress else {
                    let why = "the Host took the hello and named no limits for activity";
                    return Err(Lost::Refused(why.to_owned()));
                };
                self.advertise(ingress);
                Ok(())
            }
            SendOutcome::Rejected => {
                let reason = outcome.reason.unwrap_or(RefusalReason::Unknown);
                let why = reason.as_str().to_owned();
                Err(Lost::Halt(Halt::HelloRefused(why)))
            }
        }
    }

    async fn events(&self, query: EventsPollQuery) -> Result<EventsPollResponse, Lost> {
        let EventsPollQuery { after_seq, cursor } = query;
        let mut path = format!(
            "{EVENTS}?cursor={}",
            cursor.map_or(0, |cursor| cursor.get())
        );
        if let Some(after) = after_seq {
            path += &format!("&afterSeq={}", after.get());
        }
        let request = Request {
            path: &path,
            token: None,
            ask: Ask::Get,
            deadline: DEADLINE,
            idempotency_key: None,
            max_answer_bytes: MOST_PAGE_BYTES,
        };
        let mut introduced = self.introduced().clone();
        let answer = tokio::select! {
            answer = self.session.ask(request) => answer?,
            Ok(()) = introduced.changed() => {
                return Err(unavailable("this device has something new to say", None));
            }
        };
        let page: EventsPollResponse = read(EVENTS, &success(EVENTS, answer)?)?;
        self.advertise(&page.ingress);
        Ok(page)
    }

    async fn messages(&self, request: &MessagesSendRequest) -> Result<MessagesSendResponse, Lost> {
        let request = Request {
            path: MESSAGES,
            token: None,
            ask: Ask::Post(&request.encode()),
            deadline: DEADLINE,
            idempotency_key: None,
            max_answer_bytes: MOST_OUTCOME_BYTES,
        };
        read(
            MESSAGES,
            &success(MESSAGES, self.session.ask(request).await?)?,
        )
    }
}

/// What the messages about tasks need to know of a connection.
#[derive(Clone, Debug)]
pub struct Speaker {
    pub device_id: String,
    pub client_version: Option<ClientVersion>,
    /// `None` until the Host has taken a hello.
    pub ingress: watch::Receiver<Option<ActivityIngress>>,
}

/// A message of this device, encoded. `id` is a UUID.
pub(crate) fn frame(id: String, task_id: Option<String>, payload: &Payload) -> String {
    let header = Header {
        id,
        ts: now(),
        task_id,
        session_ref: None,
        seq: None,
    };
    let text = Envelope::new(header, payload).map(|envelope| envelope.encode());
    let Ok(Ok(text)) = text else {
        unreachable!("the header follows the rules, and a payload is JSON")
    };
    text
}

/// The clock of this machine, in the form of the wire.
pub(crate) fn now() -> String {
    time(SystemTime::now())
}

pub(crate) fn time(at: SystemTime) -> String {
    let since = at.duration_since(UNIX_EPOCH);
    date_time(since.unwrap_or_default().as_millis() as u64)
}

/// The database that `file` is, or that SQLite made it for.
fn database(file: &str) -> Option<&str> {
    let of_sqlite = ["-wal", "-shm", "-journal"];
    let database = of_sqlite.iter().find_map(|end| file.strip_suffix(end));
    let database = database.unwrap_or(file);
    let name = [MAILBOX, JOURNAL, PROFILES, MEMBERS]
        .iter()
        .find_map(|kind| database.strip_prefix(kind))?;
    let digest = name.strip_suffix(DATABASE)?;
    let is_ours = digest.len() == 32 && digest.bytes().all(|byte| byte.is_ascii_hexdigit());
    is_ours.then_some(database)
}

fn batch(message: &str) -> MessagesSendRequest {
    let batch = Entry::new(message).and_then(|entry| MessagesSendRequest::new(vec![entry]));
    let Ok(batch) = batch else {
        unreachable!("an envelope has a version and an id")
    };
    batch
}

fn unavailable(reason: impl ToString, retry_after: Option<Duration>) -> Lost {
    Lost::Unavailable {
        reason: reason.to_string(),
        retry_after,
    }
}

fn no_token(error: IdentityError) -> Lost {
    match error {
        IdentityError::Revoked => Lost::Halt(Halt::Revoked),
        IdentityError::Unpaired
        | IdentityError::Entry
        | IdentityError::PairingUnfinished
        | IdentityError::PairingElsewhere(_)
        | IdentityError::InstalledElsewhere(_) => Lost::Halt(Halt::Identity(error.to_string())),
        IdentityError::Refused { retry_after } => unavailable(error, Some(retry_after)),
        IdentityError::Status { retry_after, .. } => unavailable(error, retry_after),
        IdentityError::Http(_)
        | IdentityError::Answer(_)
        | IdentityError::Slot(_)
        | IdentityError::Homes(_)
        | IdentityError::KeyStore(_)
        | IdentityError::Random
        | IdentityError::ShutDown
        | IdentityError::Claim(_)
        | IdentityError::Canonical(_)
        | IdentityError::CodeRejected
        | IdentityError::PairingBusy => unavailable(error, None),
    }
}

/// The body of a success, or what the refusal means.
fn success(path: &str, answer: Answer) -> Result<String, Lost> {
    /// The code of a refusal, when the Host wrote it.
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Refusal {
        error: String,
        /// Every Host that means its messages by `cursor_too_old` says where they begin.
        recoverable_from: Option<serde_json::Value>,
    }

    let Answer {
        status,
        retry_after,
        body: text,
    } = answer;
    if (200..300).contains(&status) {
        return Ok(text);
    }
    let refusal: Option<Refusal> = serde_json::from_str(&text).ok();
    let (error, recoverable_from) = refusal.map_or_else(Default::default, |refusal| {
        (refusal.error, refusal.recoverable_from)
    });
    let recoverable_from = recoverable_from.and_then(|from| Count::new(from.as_i64()?).ok());
    // Only a text that can be a code goes into a log.
    let is_code = error.len() <= 64 && error.bytes().all(|byte| (b' '..=b'~').contains(&byte));
    let shown = if is_code { &*error } else { "" };
    let why = format!("the Host answered {path} with status {status} {shown}");
    let why = why.trim_end();
    match (status, &*error) {
        (409, "cursor_too_old") if recoverable_from.is_some() => {
            Err(Lost::Halt(Halt::CursorTooOld))
        }
        (409, "storage_entitlement_missing") | (300..400 | 408 | 425 | 429 | 501.., _) => {
            Err(unavailable(why, retry_after))
        }
        _ => Err(Lost::Refused(why.to_owned())),
    }
}

fn read<T: Body>(path: &str, text: &str) -> Result<T, Lost> {
    T::decode(text).map_err(|error| {
        let why = format!("the answer of the Host to {path} cannot be read: {error}");
        Lost::Refused(why)
    })
}
