//! `agent.input.preparation`. It carries no tools and no runtime identity, which only the device
//! can observe. Every object is strict, because it is control data.

use super::common::{AgentRef, BlobRef, ContentHash, OpaqueId, Timestamp, ToolsetId, Uuid};
use super::format::{bytes, length, matches};
use super::json::{Json, Number};
use super::schema::{
    Check, Checked, List, Nullable, PayloadError, Positive, Result, UniqueList, Wire, closed,
    object, record, text,
};
use super::sealed::error;
use crate::scalar::has_control;

text! {
    /// One line of opaque text, such as a base URL.
    OpaqueText = |text| {
        length(text, 1, 2048)?;
        matches(!has_control(text), "text without control characters")
    };
    /// The effort token of a provider for one thinking level.
    EffortToken = |text| {
        length(text, 1, 64)?;
        let valid = text
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'));
        matches(valid, "letters, digits, `_` and `-`")
    };
    /// A context document of at most 64 KiB. A longer one travels as a blob.
    InlineContext = |text| bytes(text, 64 * 1024);
}

closed! {
    /// The memory mode of a preparation, which is never a default.
    PreparedMemory { None = "none", Read = "read", ReadWrite = "read-write", }
}
closed! { ModelApi { OpenaiCompletions = "openai-completions", } }
closed! { ModelInput { Text = "text", Image = "image", } }
closed! {
    MaxTokensField { MaxCompletionTokens = "max_completion_tokens", MaxTokens = "max_tokens", }
}
closed! {
    ThinkingFormat {
        Openai = "openai",
        Openrouter = "openrouter",
        Deepseek = "deepseek",
        Together = "together",
        Baseten = "baseten",
        Zai = "zai",
        Qwen = "qwen",
        ChatTemplate = "chat-template",
        QwenChatTemplate = "qwen-chat-template",
        StringThinking = "string-thinking",
        AntLing = "ant-ling",
    }
}
closed! { CacheRetention { None = "none", Short = "short", Long = "long", } }
closed! { ToolChoice { Auto = "auto", None = "none", } }
closed! {
    ThinkingLevel {
        Minimal = "minimal",
        Low = "low",
        Medium = "medium",
        High = "high",
        Xhigh = "xhigh",
        Max = "max",
    }
}

record! {
    strict ModelCost {
        input: Number = "input",
        output: Number = "output",
        cache_read: Number = "cacheRead",
        cache_write: Number = "cacheWrite",
    }
}

record! {
    /// All levels are present. `null` says that the model has no such level.
    strict ThinkingLevelMap {
        off: Nullable<EffortToken> = "off",
        minimal: Nullable<EffortToken> = "minimal",
        low: Nullable<EffortToken> = "low",
        medium: Nullable<EffortToken> = "medium",
        high: Nullable<EffortToken> = "high",
        xhigh: Nullable<EffortToken> = "xhigh",
        max: Nullable<EffortToken> = "max",
    }
}

record! {
    /// An absent flag is not `false`.
    strict ModelCompat {
        supports_store: Option<bool> = "supportsStore",
        supports_developer_role: Option<bool> = "supportsDeveloperRole",
        supports_reasoning_effort: Option<bool> = "supportsReasoningEffort",
        supports_usage_in_streaming: Option<bool> = "supportsUsageInStreaming",
        max_tokens_field: Option<MaxTokensField> = "maxTokensField",
        thinking_format: Option<ThinkingFormat> = "thinkingFormat",
        zai_tool_stream: Option<bool> = "zaiToolStream",
    }
}

record! {
    /// The exact model that the request compiles for.
    strict PreparationModel {
        id: OpaqueId = "id",
        name: OpaqueId = "name",
        api: ModelApi = "api",
        provider: OpaqueId = "provider",
        base_url: OpaqueText = "baseUrl",
        reasoning: bool = "reasoning",
        input: List<ModelInput, 1, 8> = "input",
        cost: ModelCost = "cost",
        context_window: Positive = "contextWindow",
        max_tokens: Positive = "maxTokens",
        thinking_level_map: Option<ThinkingLevelMap> = "thinkingLevelMap",
        compat: Option<ModelCompat> = "compat",
    }
}

record! {
    /// The options that change the request body.
    strict PreparationOptions {
        cache_retention: CacheRetention = "cacheRetention",
        max_tokens: Positive = "maxTokens",
        temperature: Option<Number> = "temperature",
        tool_choice: Option<ToolChoice> = "toolChoice",
        reasoning_effort: Option<ThinkingLevel> = "reasoningEffort",
    }
}

record! {
    strict PreparationSelection {
        model: PreparationModel = "model",
        options: PreparationOptions = "options",
    }
}

record! {
    /// The source snapshot of the Host, which the receipt repeats.
    strict PreparationSource {
        revision: OpaqueId = "revision",
        digest: OpaqueId = "digest",
    }
}

record! {
    strict CounterTarget {
        endpoint: OpaqueText = "endpoint",
        model_id: OpaqueId = "modelId",
    }
}

record! {
    /// The ruling of the Host on the parts of the request that its accounting already counts.
    strict AccountingPolicy {
        revision: OpaqueId = "revision",
        ruled_runtime: OpaqueId = "ruledRuntime",
        ruled_target: CounterTarget = "ruledTarget",
        ruled_residual_keys: List<OpaqueId, 0, 64> = "ruledResidualKeys",
    }
}

record! {
    strict InlineContextDocument {
        inline: InlineContext = "inline",
    }
}

record! {
    /// The device verifies the bytes against `contentHash`, not against what the store says.
    strict BlobContextDocument {
        blob_ref: BlobRef = "blobRef",
        content_hash: ContentHash = "contentHash",
    }
}

impl Check for BlobContextDocument {
    fn check(&self) -> Result<(), PayloadError> {
        if self.blob_ref.content_hash != self.content_hash {
            return Err(error("contentHash", "must equal `contentHash`").at("blobRef"));
        }
        Ok(())
    }
}

/// Where the context document of the Host is.
#[derive(Clone, Debug, PartialEq)]
pub enum ContextDocument {
    Inline(InlineContextDocument),
    Blob(Checked<BlobContextDocument>),
}

impl Wire for ContextDocument {
    fn read(json: Json) -> Result<Self> {
        let object = object(json)?;
        if object.get("inline").is_some() {
            InlineContextDocument::read(Json::Object(object)).map(Self::Inline)
        } else {
            Checked::read(Json::Object(object)).map(Self::Blob)
        }
    }

    fn write(&self) -> Json {
        match self {
            Self::Inline(document) => document.write(),
            Self::Blob(document) => document.write(),
        }
    }
}

record! {
    /// server -> installation: prepare one input. The tenant and the device come from the record of
    /// the device and never from here.
    strict InputPreparation {
        agent_memory: PreparedMemory = "agentMemory",
        request_id: Uuid = "requestId",
        agent_ref: AgentRef = "agentRef",
        profile_id: OpaqueId = "profileId",
        policy_revision: OpaqueId = "policyRevision",
        source: PreparationSource = "source",
        selection: PreparationSelection = "selection",
        deadline_at: Timestamp = "deadlineAt",
        context: ContextDocument = "context",
        required_toolsets: UniqueList<ToolsetId, 0, 17> = "requiredToolsets",
        accounting_policy_ref: Option<AccountingPolicy> = "accountingPolicyRef",
    }
}
