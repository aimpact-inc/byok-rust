//! Shapes that more than one message uses.

use super::format::{bytes, is_ascii_token, is_uuid, length, matches};
use super::schema::{
    Check, Count, Int, List, PayloadError, Rule, UniqueList, closed, open, record, text,
};
use crate::scalar::{Fraction, Zone, has_control, is_date_time, is_digest, is_js_space, is_slug};

const SLUG: &str = "lowercase letters and digits joined by single separators";
const NO_CONTROL: &str = "text without control characters";
const DATE_TIME: &str = "an ISO 8601 date-time with seconds";

/// The SDK owns the directory `<root>/agents/<agentId>` on every OS, Windows included.
fn is_portable_segment(text: &str) -> bool {
    let stem_end = text.find('.');
    let stem = &text[..stem_end.unwrap_or(text.len())];
    let device = ["con", "prn", "aux", "nul"]
        .iter()
        .any(|name| stem.eq_ignore_ascii_case(name))
        || (stem.len() == 4
            && matches!(stem.as_bytes()[3], b'1'..=b'9')
            && ["com", "lpt"].iter().any(|name| {
                stem.get(..3)
                    .is_some_and(|start| start.eq_ignore_ascii_case(name))
            }));
    // `.` in the TypeScript pattern `(?:\..*)?$` stops at a line separator, so such a name passes.
    let reserved = device && !text.contains(['\u{2028}', '\u{2029}']);
    !text.contains(['\\', '/', ':', '<', '>', '"', '|', '?', '*'])
        && !text.ends_with(['.', ' '])
        && !reserved
}

fn agent_ref_value(text: &str) -> Result<(), Rule> {
    length(text, 1, 160)?;
    bytes(text, 160)?;
    matches(!has_control(text), NO_CONTROL)
}

fn logical_id(text: &str) -> Result<(), Rule> {
    length(text, 1, 128)?;
    matches(is_slug(text, &['.', '_', '-']), SLUG)
}

fn opaque_id(text: &str) -> Result<(), Rule> {
    length(text, 1, 512)?;
    matches(!has_control(text), NO_CONTROL)
}

fn ascii_token(text: &str) -> Result<(), Rule> {
    length(text, 1, 64)?;
    matches(is_ascii_token(text), "printable ASCII without spaces")
}

/// A signed 32-bit limit of the egress policy.
pub type Limit = Int<1, 2_147_483_647>;

/// The logical MCP toolsets that one device advertises.
pub type ConfiguredToolsets = UniqueList<ToolsetId, 0, 64>;

/// The TypeScript pattern has the flags `iu`, so U+017F folds to `s` and U+212A folds to `k`.
fn is_mime(character: char) -> bool {
    character.is_ascii_alphanumeric() || "!#$&^_.+-\u{17f}\u{212a}".contains(character)
}

fn single_line(text: &str, maximum: usize) -> Result<(), Rule> {
    length(text, 1, maximum)?;
    matches(!has_control(text), NO_CONTROL)
}

text! {
    /// `sha256:` and 64 lowercase hexadecimal digits.
    ContentHash = |text| matches(is_digest(text, "sha256:"), "a lowercase `sha256:` digest");
    Uuid = |text| matches(is_uuid(text), "a UUID");
    NonEmpty = |text| matches(!text.is_empty(), "text that is not empty");
    /// An Agent id is one pathname segment on every OS.
    AgentId = |text| {
        agent_ref_value(text)?;
        matches(is_portable_segment(text), "one portable pathname segment")
    };
    AgentProfileRevision = agent_ref_value;
    /// The identity of an advertised executor.
    HarnessId = |text| {
        logical_id(text)?;
        matches(!text.starts_with(|first: char| first.is_ascii_digit()), "an id that starts with a letter")
    };
    ToolsetId = logical_id;
    SkillId = logical_id;
    TerminalContract = logical_id;
    /// A host-owned identity or digest that this codec does not interpret.
    OpaqueId = opaque_id;
    ReasoningEffort = ascii_token;
    ServiceTier = ascii_token;
    ModelName = |text| length(text, 1, 160);
    ClientVersion = |text| length(text, 1, 128);
    SessionRef = |text| length(text, 1, 512);
    PolicyRevision = |text| single_line(text, 160);
    MessageContract = |text| {
        length(text, 1, 160)?;
        let valid = text.starts_with(|first: char| first.is_ascii_alphanumeric())
            && text.bytes().all(|byte| {
                byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b':' | b'/' | b'-')
            });
        matches(valid, "a portable identifier")
    };
    MimeType = |text| {
        length(text, 3, 255)?;
        let valid = text.split_once('/').is_some_and(|(kind, subtype)| {
            [kind, subtype].iter().all(|part| !part.is_empty() && part.chars().all(is_mime))
        });
        matches(valid, "a type/subtype value")
    };
    /// A date-time with `Z` or an offset.
    Timestamp = |text| matches(is_date_time(text, Zone::UtcOrOffset, Fraction::Any), DATE_TIME);
    /// A date-time with `Z`.
    UtcTimestamp = |text| matches(is_date_time(text, Zone::Utc, Fraction::Any), DATE_TIME);
    /// `YYYY-MM-DDTHH:MM:SS.sssZ`, the only form with one spelling for each instant.
    UtcMilliseconds = |text| {
        matches(is_date_time(text, Zone::Utc, Fraction::Milliseconds), "a UTC date-time with milliseconds")
    };
    ToolCallId = |text| matches(!text.chars().all(is_js_space), "text that is not blank");
    ProviderProfileRef = |text| {
        length(text, 1, 64)?;
        matches(is_slug(text, &['_', '-']), SLUG)
    };
    ProviderProfileRevision = |text| {
        matches(is_decimal(text, 20) || text == "0", "a canonical decimal of at most 20 digits")
    };
    /// A canonical positive decimal within the PostgreSQL BIGINT range.
    HomeProfileRevision = |text| {
        let in_range = text.parse::<i64>().is_ok();
        matches(is_decimal(text, 19) && in_range, "a canonical decimal from 1 to 9223372036854775807")
    };
}

fn is_decimal(text: &str, digits: usize) -> bool {
    text.len() <= digits
        && text.starts_with(|first: char| ('1'..='9').contains(&first))
        && text.bytes().all(|byte| byte.is_ascii_digit())
}

record! {
    /// A payload that travels outside the envelope.
    strip BlobRef {
        blob_id: String = "blobId",
        content_hash: ContentHash = "contentHash",
        size: Count = "size",
        content_type: String = "contentType",
        url: Option<String> = "url",
    }
}

record! {
    strict AgentRef {
        agent_id: AgentId = "agentId",
        profile_revision: AgentProfileRevision = "profileRevision",
    }
}

record! {
    /// The Agent of an Agent home projection, whose revision is comparable.
    strict HomeAgentRef {
        agent_id: AgentId = "agentId",
        profile_revision: HomeProfileRevision = "profileRevision",
    }
}

record! {
    /// The executor that claimed a task. Its terminal echoes it.
    strict ClaimedExecutor {
        id: HarnessId = "id",
    }
}

closed! {
    /// The runtimes that wire v9 names. Other adapters use [`HarnessId`].
    RuntimeId { Pi = "pi", Claude = "claude", Codex = "codex", Agy = "agy", }
}

record! {
    /// What the adapter of one executor supports. An absent field is unknown, not `false`.
    strip RuntimeCapabilities {
        steer: Option<bool> = "steer",
        images: Option<bool> = "images",
        resume: Option<bool> = "resume",
        approval_interactive: Option<bool> = "approvalInteractive",
        mcp_toolsets: Option<bool> = "mcpToolsets",
        skills: Option<bool> = "skills",
        message_draft: Option<bool> = "messageDraft",
        tool_authorization_auto: Option<bool> = "toolAuthorizationAuto",
        durable_lane: Option<bool> = "durableLane",
        prepared_lane: Option<bool> = "preparedLane",
        isolation: Option<Isolation> = "isolation",
    }
}

record! {
    /// The sources of user context that a runtime can keep out.
    strip Isolation {
        user_instructions: Option<bool> = "userInstructions",
        user_output_style: Option<bool> = "userOutputStyle",
        user_memory: Option<bool> = "userMemory",
        user_skills: Option<bool> = "userSkills",
        user_hook_context: Option<bool> = "userHookContext",
        user_mcp_servers: Option<bool> = "userMcpServers",
        session_persistence: Option<bool> = "sessionPersistence",
    }
}

closed! {
    MessageContentType { Plain = "text/plain", Markdown = "text/markdown", }
}

record! {
    strict ContentReadPolicy {
        max_bytes: Limit = "maxBytes",
        allowed_mime_types: List<MimeType, 1, 32> = "allowedMimeTypes",
    }
}

closed! {
    ImageMediaType {
        Png = "image/png",
        Jpeg = "image/jpeg",
        Gif = "image/gif",
        Webp = "image/webp",
    }
}

record! {
    strict InputImage {
        blob: BlobRef = "blob",
        media_type: ImageMediaType = "mediaType",
    }
}

pub type InputImages = List<InputImage, 1, 16>;

closed! {
    ProviderModelCapability { ImageInput = "image-input", }
}

record! {
    /// A provider profile without its endpoint and credential, which stay on the device.
    strict ProviderProfileBinding {
        profile_ref: ProviderProfileRef = "profileRef",
        profile_revision: ProviderProfileRevision = "profileRevision",
        profile_hash: ContentHash = "profileHash",
        required_capabilities: UniqueList<ProviderModelCapability, 0, 8> = "requiredCapabilities",
    }
}

open! {
    /// Why a runtime was unavailable before a claim.
    RuntimeUnavailableCause {
        NotInstalled = "not_installed",
        NotExecutable = "not_executable",
        ProbeTimeout = "probe_timeout",
        ProbeFailed = "probe_failed",
        AppServerUnavailable = "app_server_unavailable",
        AcpUnavailable = "acp_unavailable",
        PlatformUnsupported = "platform_unsupported",
        EnvironmentUnavailable = "environment_unavailable",
        VersionBlocked = "version_blocked",
        RuntimeNotConfigured = "runtime_not_configured",
        RuntimeNotAllowed = "runtime_not_allowed",
        NoneAvailable = "none_available",
        AgentUserContextUnavailable = "agent_user_context_unavailable",
    }
}

text! {
    /// A token of an open vocabulary that another party owns.
    OpenToken = |text| matches(super::schema::is_open_token(text), super::schema::OPEN_TOKEN);
}

record! {
    strip RuntimeUnavailable {
        cause: RuntimeUnavailableCause = "cause",
        /// The code of a failed login-shell capture. The device owns this vocabulary.
        code: Option<OpenToken> = "code",
    }
}

impl Check for RuntimeUnavailable {
    fn check(&self) -> Result<(), PayloadError> {
        if self.code.is_some() && self.cause.as_str() != "environment_unavailable" {
            return Err(
                Rule::Relation("carries a code only with `environment_unavailable`").into(),
            );
        }
        Ok(())
    }
}
