// Writes v9.outputs.ndjson, v9.http-outputs.ndjson and v9.cases.ndjson from the TypeScript decoder.
// README.md says how to run it. The decoder gives every verdict; this file only gives the inputs.
import { readFileSync, writeFileSync } from 'node:fs';
import { pathToFileURL } from 'node:url';
import { isDeepStrictEqual } from 'node:util';

const [checkout] = process.argv.slice(2);
if (checkout === undefined) throw new Error('usage: bun generate-payloads.ts <byok-sdk checkout>');
const { decodeEnvelope } = await import(pathToFileURL(`${checkout}/packages/protocol/src/codec.ts`).href);
const { SERVER_TO_DAEMON_TYPES } = await import(pathToFileURL(`${checkout}/packages/protocol/src/messages.ts`).href);
const http: any = await import(pathToFileURL(`${checkout}/packages/protocol/src/http-api.ts`).href);
const here = (name: string) => new URL(name, import.meta.url);
const goldenLines = (name: string) => readFileSync(here(name), 'utf8').trimEnd().split('\n');
const WITHOUT_TASK_ID = [
  'agent.home.projection', 'agent.input.preparation', 'provider.provisioning.available',
  'agent.memory.intent.available', 'e2ee.key_package.available',
];

type Outcome = { output: string } | { paths: string[] };

/** `type` is a message type, or the name of an HTTP surface, which starts with a capital. */
function decode(type: string, payload: string): Outcome {
  if (/^[A-Z]/.test(type)) {
    const parsed = http[`${type}Schema`].safeParse(JSON.parse(payload));
    return parsed.success ? { output: JSON.stringify(parsed.data) } : { paths: issuePaths(parsed.error.issues, [], 0) };
  }
  const task = WITHOUT_TASK_ID.includes(type) ? '' : '"task_id":"t",';
  const seq = SERVER_TO_DAEMON_TYPES.includes(type) ? '"seq":1,' : '';
  const line = `{"v":9,"id":"00000000-0000-4000-8000-000000000001","ts":"2026-01-01T00:00:00.000Z","type":"${type}",${task}${seq}"payload":${payload}}`;
  try {
    return { output: JSON.stringify(decodeEnvelope(line).payload) };
  } catch (error: any) {
    if (error.issues === undefined) return { paths: [''] };
    return { paths: issuePaths(error.issues.issues, []) };
  }
}

/** `skip` drops the leading `payload` of a path in an envelope. */
function issuePaths(issues: any[], base: PropertyKey[], skip = 1): string[] {
  return issues.flatMap((issue) => {
    const path = [...base, ...issue.path];
    const own = issue.code === 'unrecognized_keys' ? issue.keys.map((key: string) => [...path, key]) : [path];
    const nested = (issue.errors ?? []).flatMap((branch: any[]) => issuePaths(branch, path, skip));
    return [...own.map((parts: PropertyKey[]) => parts.slice(skip).join('.')), ...nested];
  });
}

// ---------------------------------------------------------------------------
// The output of the TypeScript codec for every golden line
// ---------------------------------------------------------------------------

/** One output row for each golden line, `unchanged` when the codec writes the golden bytes. */
function record(name: string, lines: [line: number, text: string, output: string][]): void {
  const rows = lines.map(([line, text, output]) => {
    if (!isDeepStrictEqual(JSON.parse(output), JSON.parse(text))) throw new Error(`${name} ${line} changed its values`);
    return `{"line":${line},"output":${output === text ? '"unchanged"' : output}}`;
  });
  writeFileSync(here(name), `${rows.join('\n')}\n`);
  const unchanged = lines.filter(([, text, output]) => text === output).length;
  console.log(`${name}: ${lines.length} golden lines, ${unchanged} unchanged, ${lines.length - unchanged} in another key order`);
}

const envelopeRows: [number, string, string][] = [];
for (const [index, line] of goldenLines('v9.envelopes.ndjson').entries()) {
  const parsed = JSON.parse(line);
  // Lines with a version 1 sealed content stay in v9.envelopes.ndjson as release evidence and are refused on sealed.v.
  if (parsed.payload?.sealed?.v === 1) continue;
  const text = JSON.stringify(parsed.payload);
  if (!line.endsWith(`"payload":${text}}`)) throw new Error(`golden line ${index + 1} is not JSON.stringify text`);
  envelopeRows.push([index + 1, text, JSON.stringify(decodeEnvelope(line).payload)]);
}
record('v9.outputs.ndjson', envelopeRows);
record('v9.http-outputs.ndjson', goldenLines('v9.http.ndjson').map((line, index) => {
  const { surface, body } = JSON.parse(line);
  const outcome = decode(surface, body);
  if (!('output' in outcome)) throw new Error(`golden ${surface} is refused at ${outcome.paths}`);
  return [index + 1, body, outcome.output];
}));

// ---------------------------------------------------------------------------
// Valid payloads. Together they have every field of every payload and body.
// ---------------------------------------------------------------------------

const hash = `sha256:${'a'.repeat(64)}`;
const uuid = '10000000-0000-4000-8000-000000000001';
const blob = { blobId: 'b', contentHash: hash, size: 1, contentType: 'text/plain', url: 'https://blob.example/b' };
const agentRef = { agentId: 'agent-1', profileRevision: 'r7' };
const executor = { id: 'codex' };
const sealed = (category: string) => ({
  v: 2,
  suite: 'byok-sealed-v1.hkdf-sha256.aes-256-gcm',
  category,
  scope: { id: 'scope-1', epoch: 3, keyId: 'k'.repeat(22) },
  chainHead: { seq: 1, hash },
  sender: 's'.repeat(43),
  salt: 'A'.repeat(43),
  nonce: 'A'.repeat(16),
  paddedLength: 256,
  contentMac: `hmac-sha256:${'b'.repeat(64)}`,
  sig: 'A'.repeat(86),
  ciphertext: 'A'.repeat(363),
});
const { ciphertext: _, ...sealedBlob } = {
  ...sealed('task-output'),
  paddedLength: 270336,
  ciphertextRef: { blobId: 'b', contentHash: hash, size: 270352, contentType: 'application/octet-stream' },
};
const input = sealed('task-input');
const output = sealed('task-output');
const readable = { maxBytes: 1024, allowedMimeTypes: ['text/plain'] };
const egressPolicy = {
  policyRevision: 'p1',
  activity: { delivery: 'latest-value', maxCoalesceMs: 10, maxEventBytes: 1024 },
  reliable: { maxPendingEventsPerAgent: 1, maxPendingBytesPerAgent: 1024, maxPendingBytesPerTenant: 4096 },
  transfers: { workspace: readable, transcript: 'disabled', artifact: 'disabled' },
};
const providerProfile = { profileRef: 'main', profileRevision: '4', profileHash: hash, requiredCapabilities: ['image-input'] };
const usage = {
  runtime: 'codex', provider: 'openai', model: 'm', promptTokens: 1, completionTokens: 2, cachedInputTokens: 0,
  reasoningTokens: 0, stepGranularity: 'step',
  steps: [{ scope: 'root', model: 'm', inputTokens: 1, cachedInputTokens: 0, cacheWriteInputTokens: 0, outputTokens: 2, reasoningTokens: 0, totalTokens: 3 }],
  stepsTruncated: true, durationMs: 5, clientVersion: '0.57.0', reportedAt: '2026-01-02T00:05:00.000Z',
};
const preparedObservation = { requestDigest: 'd', initialPromptTokens: 5, maxPromptTokens: 9 };
const evidence = {
  agentRef,
  agentHomeProjection: { profileRevision: '7', projectionHash: hash },
  agentHomeMemoryChange: { outcome: 'reader-attributed', paths: ['MEMORY.md'] },
  residentMemoryOverLimit: { byteCount: 9000 },
};
const admission = { totalMs: 9, agentHomeWaitMs: 1, messageHelperPreflightMs: 1, resultHelperPreflightMs: 1, toolsetProbeMs: 1, runtimeLaunchMs: 1 };
const runtimeUnavailable = { cause: 'environment_unavailable', code: 'shell_timeout' };
const agentPath = ['reviewer'];
const mcp = { server: 'docs', tool: 'search' };
const spill = { field: 'input', totalBytes: 100, omittedBytes: 90, contentType: 'application/json' };
const schema = { type: 'object', properties: { a: { type: ['string', 'null'], minLength: 1 } }, required: ['a'], additionalProperties: false };

const homeAgentRef = { agentId: 'agent-1', profileRevision: '7' };
const contentRequest = {
  surface: 'workspace', actor: { kind: 'user', id: 'u' }, agentRef, sessionRef: 's', runtime: 'pi', cwd: '/agents/agent-1',
  policyRevision: 'p1', target: 'notes/today.md', mimeType: 'text/plain', decodeAs: 'utf8',
};
const message = { agentRef, sessionRef: 's', contract: 'example.message.v1', messageId: uuid, cursor: 1 };
const harness = {
  id: 'pi', version: '0.87.1', authPresent: true, readerResourceFolders: false,
  capabilities: {
    steer: true, resume: true, isolation: { userMemory: true }, selectionModes: ['byok', 'byok-profile'], defaultModelModes: ['byok'],
    effort: true, serviceTier: true, serviceTierFallback: false, accounts: true, byokProviderId: 'google',
  },
  versionPolicy: { state: 'allow', minimumVersion: '0.80.0' },
};
const unavailable = { id: 'codex', cause: 'not_installed', retryable: true };
const digest = 'A'.repeat(43);
const ingress = { activityMaxEvents: 50, activityMaxBytes: 65536 };
const hex64 = 'a'.repeat(64);
const commit40 = 'b'.repeat(40);
const packageRuntime = {
  packageName: '@acme/pi', packageVersion: '0.87.1', tarballIntegrity: 'sha512-abc+/123==',
  provenanceDigest: hex64, closureDigest: hex64, upstreamCommit: commit40,
  envelopeFormat: 'v3', requestFormat: 'openai-completions', compilerVersion: 3,
};
const programRuntime = { name: 'pi-runtime', version: '0.1.0', commit: commit40 };
const preparationReceiptPackage = {
  reference: 'prep-1',
  state: 'prepared',
  binding: {
    terminalProjection: { mode: 'result-document', contract: 'report.v1', schema },
    agentMemory: 'none',
    scopeId: 'scope-1',
    deviceId: 'device-1',
    agentRef: 'agent-1',
    profileId: 'profile-1',
    profileRevision: 'r7',
    source: { revision: 'r1', digest: 'd1' },
    target: { endpoint: 'https://provider.example/v1', modelId: 'm' },
    policyRevision: 'limits-1',
    runtime: packageRuntime,
    requestDigest: 'req-digest-1',
    accountingPolicyRef: {
      revision: 'acct-1',
      ruledRuntime: '@acme/pi@0.87.1',
      ruledTarget: { endpoint: 'https://provider.example/v1', modelId: 'm' },
      ruledResidualKeys: ['stream'],
    },
  },
  artifact: {
    requestDigest: 'art-req-1',
    envelopeDigest: 'env-1',
    toolManifestDigest: 'tm-1',
    requestBytes: 1200,
    projectionBytes: 1180,
    projection: { version: 3, kind: 'content_complete', digest: hex64 },
    residual: [{ key: 'stream', valueClass: 'boolean' }],
    observationDigest: 'obs-1',
    toolBindingDigest: 'tb-1',
    toolNames: ['search'],
  },
  counter: {
    method: 'provider.tokenizer',
    methodVersion: '1',
    authority: 'test_fixture',
    value: 42,
    coverage: { covered: true, reason: 'ok' },
    providerEvidence: {
      projectionDigest: hex64,
      endpoint: 'https://provider.example/v1',
      modelId: 'm',
      asserted: { httpStatus: 200, usageFields: { input_tokens: 42 }, responseDigest: 'resp-1' },
    },
    target: { endpoint: 'https://provider.example/v1', modelId: 'm' },
    calledAt: '2026-01-01T00:00:01.000Z',
    completedAt: '2026-01-01T00:00:02.000+08:00',
  },
  ready: false,
  readinessReasons: ['counter_authority_not_production'],
  detail: 'fixture',
  artifactExpiresAt: '2026-01-01T00:10:00.000Z',
};
const preparationReceiptProgram = {
  reference: 'prep-2',
  state: 'prepared',
  binding: {
    agentMemory: 'read',
    scopeId: 'scope-1',
    deviceId: 'device-1',
    agentRef: 'agent-1',
    profileId: 'profile-1',
    profileRevision: 'r7',
    source: { revision: 'r1', digest: 'd1' },
    target: { endpoint: 'https://provider.example/v1', modelId: 'm' },
    policyRevision: 'limits-1',
    runtime: programRuntime,
    requestDigest: 'req-digest-2',
  },
  ready: true,
  readinessReasons: [],
  artifactExpiresAt: '2026-01-01T00:10:00Z',
};

const bases: Record<string, [type: string, payload: any]> = {
  offer: ['task.offer', {
    instruction: 'do it', coordinator: true, agentRef, session: { mode: 'resume', sessionRef: 's' },
    images: [{ blob, mediaType: 'image/png' }], agentMemory: 'read-write', agentMemoryCommit: 'on-success',
    requiredToolsets: ['docs', 'web.search'], requiredSkills: ['review', 'write'],
    target: {
      lane: 'harness', harnessId: 'claude', selection: { mode: 'byok-profile', providerProfile, modelId: 'm' },
      effort: 'high', serviceTier: 'fast', serviceTierFallback: 'default', account: uuid,
    },
    terminalProjection: { mode: 'result-document', contract: 'report.v1', schema },
    limits: { maxDurationMs: 60000 }, egressPolicy,
    messageEgress: { mode: 'required', contract: 'example.message.v1', contentType: 'text/markdown', maxBytes: 1024 },
  }],
  'offer.reader': ['task.offer', {
    instruction: { blobRef: blob }, agentRef, session: { mode: 'fresh' }, agentMemory: 'read-if-admitted',
    nativeSessions: { fromMs: -5, toMs: 5 }, homeAccess: 'memory-reader', target: { lane: 'auto' },
    terminalProjection: { mode: 'none' }, egressPolicy,
  }],
  'offer.prepared': ['task.offer', {
    agentRef, session: { mode: 'fresh' }, preparation: { reference: 'r', requestDigest: 'd', artifactDigest: 'a' },
    agentMemory: 'none', target: { lane: 'harness', harnessId: 'pi', selection: { mode: 'byok', providerId: 'openai', modelId: 'm' } }, egressPolicy,
  }],
  'offer.sealed': ['task.offer', {
    sealing: { scopeId: 'scope-1', epoch: 3, categories: ['task-input', 'agent-message', 'task-output', 'memory-projection'] },
    sealed: input, routineRef: { routineId: 'r', definitionVersion: 0, notAfter: '2026-02-28T23:59:59.999Z' },
    agentRef, session: { mode: 'fresh' }, target: { lane: 'harness', harnessId: 'codex', selection: { mode: 'subscription', modelId: 'm' } }, egressPolicy,
  }],
  'offer.sealed-output': ['task.offer', {
    instruction: 'do it', sealing: { scopeId: 'scope-1', epoch: 3, categories: ['task-output'] },
    agentRef, session: { mode: 'resume', sessionRef: 's' }, images: [{ blob, mediaType: 'image/png' }],
    target: { lane: 'harness', harnessId: 'claude', selection: { mode: 'adapter-model', modelId: 'm' } },
  }],
  approve: ['task.approve', { approvalId: 'a' }],
  reject: ['task.reject', { reason: 'no', approvalId: 'a' }],
  cancel: ['task.cancel', { reason: 'stop' }],
  steer: ['task.steer', { text: 'faster', images: [{ blob, mediaType: 'image/webp' }] }],
  'steer.sealed': ['task.steer', { steerId: uuid, sealed: input }],
  claim: ['task.claim', {
    deviceId: 'd', agentRef, executor,
    capabilities: {
      steer: true, images: true, resume: true, approvalInteractive: true, mcpToolsets: true, skills: true, messageDraft: true,
      toolAuthorizationAuto: true, durableLane: false, preparedLane: false,
      isolation: { userInstructions: true, userOutputStyle: true, userMemory: true, userSkills: true, userHookContext: true, userMcpServers: true, sessionPersistence: true },
    },
    admission,
  }],
  started: ['task.started', {}],
  decline: ['task.decline', { reason: 'no runtime', retryable: true, agentRef, code: 'runtime_unavailable', runtimeUnavailable, admission }],
  'decline.sealed': ['task.decline', { sealed: output, retryable: true, agentRef, code: 'runtime_unavailable', runtimeUnavailable, admission }],
  progress: ['task.progress', {
    seq: -1,
    events: [
      { type: 'progress', text: 'hi', agentPath },
      { type: 'tool_use', agentPath, tool: 'search', mcp, input: { q: null }, toolCallId: 'c', spill: { ...spill, blob } },
      { type: 'tool_result', agentPath, tool: 'search', mcp, output: null, toolCallId: 'c', isError: false, spill: { ...spill, field: 'output', unstoredReason: 'offline' } },
      { type: 'artifact', name: 'a', contentType: 'text/plain' },
      { type: 'turn_end' },
      { type: 'service_tier', serviceTier: 'fast' },
      { type: 'error', message: 'bad', agentPath },
      { type: 'subagent_start', agentPath },
      { type: 'subagent_end', agentPath },
      {
        type: 'usage', agentPath, inputTokens: 1, cachedInputTokens: 1, cacheWriteInputTokens: 1, outputTokens: 1, reasoningTokens: 1,
        totalTokens: 5, contextTokens: 5, contextWindow: 200000, contextSource: 'provider', model: 'm',
      },
    ],
  }],
  'progress.sealed': ['task.progress', { sealed: output, seq: 4 }],
  artifact: ['task.artifact', { name: 'a', contentType: 'text/plain', inline: 'body', blobRef: blob }],
  'artifact.sealed': ['task.artifact', { sealed: sealedBlob, name: 'a', contentType: 'text/plain', artifactId: uuid }],
  await: ['task.await_approval', { summary: 'may I', approvalId: 'a' }],
  'await.sealed': ['task.await_approval', { sealed: output, approvalId: 'a' }],
  complete: ['task.complete', {
    executor, summary: 's', finalMessage: 'f', sessionRef: 's', artifactRefs: [blob], document: { b: 1, a: [null, 1.5] }, usage, preparedObservation, ...evidence,
  }],
  'complete.sealed': ['task.complete', { sealed: output, executor, sessionRef: 's', usage, ...evidence }],
  fail: ['task.fail', {
    recovery: { kind: 'daemon_interrupted', offerId: uuid }, executor, reason: 'r', retryable: true,
    failure: { class: 'quota', resetsAt: '2026-01-01T00:00:00Z', scope: 'model' }, usage, preparedObservation, ...evidence,
  }],
  'fail.sealed': ['task.fail', { sealed: output, recovery: { kind: 'daemon_interrupted', offerId: uuid }, executor, retryable: true, failure: { class: 'auth' }, usage, ...evidence }],
  cancelled: ['task.cancelled', { executor, reason: 'r', usage, ...evidence }],
  'cancelled.sealed': ['task.cancelled', { sealed: output, executor, usage, ...evidence }],
  'approval-resolved': ['task.approval_resolved', { approvalId: '', decision: 'approve', resolvedBy: 'local', at: '2026-01-01T00:00:00+08:00' }],
  'steer-refused': ['task.steer_refused', { steerMessageId: uuid, reason: 'task_not_active' }],
  hello: ['conn.hello', {
    protocolVersions: [9], capabilities: ['blob-upload'], deviceId: 'd', productId: 'p', clientVersion: '0.57.0',
    harnesses: [harness], runtimeUnavailable: [unavailable], configuredToolsets: ['docs'], cursor: -1,
  }],
  egress: ['agent.egress.reliable', {
    agentRef, sessionRef: 's', policyRevision: 'p1', eventId: uuid, cursor: 1, payload: { b: 1, a: [null] }, contentHash: hash, byteCount: 19,
  }],
  ack: ['agent.egress.ack', { agentRef, sessionRef: 's', policyRevision: 'p1', eventId: uuid, cursor: 1, receiptId: uuid }],
  read: ['agent.content.read', { requestId: uuid, ...contentRequest, policy: readable }],
  'receipt.allowed': ['agent.content.receipt', {
    requestId: uuid, eventId: uuid, cursor: 1, ...contentRequest, decision: 'allowed', byteCount: 1, contentHash: hash, blobRef: blob,
  }],
  'receipt.denied': ['agent.content.receipt', {
    requestId: uuid, eventId: uuid, cursor: 1, ...contentRequest, decision: 'denied', byteCount: 0, reason: 'symlink',
  }],
  projection: ['agent.home.projection', {
    requestId: uuid, agentRef: homeAgentRef, hostRevision: 0, projectionHash: hash, projection: { name: 'n' },
  }],
  draft: ['agent.message.draft', { agentRef, revision: 1, offset: 0, text: 'hi', overflow: true }],
  publish: ['agent.message.publish', { ...message, contentType: 'text/plain', body: 'hello', contentHash: hash, byteCount: 5 }],
  'publish.sealed': ['agent.message.publish', { ...message, contentType: 'text/markdown', sealed: sealed('agent-message') }],
  disposition: ['agent.message.disposition', { ...message, outcome: 'held', receiptId: uuid, reasonCode: 'quota:daily', contentHash: hash }],
  'disposition.sealed': ['agent.message.disposition', { ...message, outcome: 'accepted', receiptId: uuid, contentMac: sealed('agent-message').contentMac }],
  preparation: ['agent.input.preparation', {
    agentMemory: 'read', requestId: uuid, agentRef, profileId: 'profile', policyRevision: 'limits-1',
    source: { revision: 'r1', digest: 'd' },
    selection: {
      model: {
        id: 'm', name: 'M', api: 'openai-completions', provider: 'p', baseUrl: 'https://provider.example/v1', reasoning: true,
        input: ['text', 'image'], cost: { input: 3, output: 15, cacheRead: 0.3, cacheWrite: -3.75 }, contextWindow: 200000, maxTokens: 8192,
        thinkingLevelMap: { off: null, minimal: 'min', low: 'low', medium: 'medium', high: 'high', xhigh: null, max: null },
        compat: {
          supportsStore: true, supportsDeveloperRole: false, supportsReasoningEffort: true, supportsUsageInStreaming: true,
          maxTokensField: 'max_tokens', thinkingFormat: 'openai', zaiToolStream: false,
        },
      },
      options: { cacheRetention: 'short', maxTokens: 4096, temperature: 0.5, toolChoice: 'auto', reasoningEffort: 'medium' },
    },
    deadlineAt: '2026-01-01T00:01:00.000+08:00', context: { inline: '{}' }, requiredToolsets: ['team'],
    accountingPolicyRef: { revision: 'r', ruledRuntime: 'pi', ruledTarget: { endpoint: 'e', modelId: 'm' }, ruledResidualKeys: ['stream'] },
  }],
  'preparation.blob': ['agent.input.preparation', {
    agentMemory: 'none', requestId: uuid, agentRef, profileId: 'profile', policyRevision: 'limits-1', source: { revision: 'r1', digest: 'd' },
    selection: {
      model: {
        id: 'm', name: 'M', api: 'openai-completions', provider: 'p', baseUrl: 'u', reasoning: false, input: ['text'],
        cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 }, contextWindow: 1, maxTokens: 1,
      },
      options: { cacheRetention: 'none', maxTokens: 1 },
    },
    deadlineAt: '2026-01-01T00:01:00Z', context: { blobRef: blob, contentHash: hash }, requiredToolsets: [],
  }],
  provisioning: ['provider.provisioning.available', { requestId: uuid }],
  'memory-intent': ['agent.memory.intent.available', { intentId: uuid, agentRef: homeAgentRef }],
  'key-package': ['e2ee.key_package.available', { scopeId: 'scope-1', epoch: 1 }],
  'pair-request': ['PairRequest', { pairingCode: 'c', deviceName: 'n', devicePublicKey: 'k', machineId: 'a'.repeat(64), expectedDeviceDigest: digest }],
  'pair-response': ['PairResponse', { deviceId: 'd', accessToken: 't', refreshHint: 'h', expiresIn: 3600, tenantId: 'tenant 1' }],
  superseded: ['PairSupersededResponse', { error: 'pairing superseded', code: 'pairing_superseded', currentDeviceDigest: digest }],
  'code-invalid': ['PairingCodeInvalidResponse', { error: 'invalid pairing code', code: 'pairing_code_invalid' }],
  'challenge-request': ['ChallengeRequest', { deviceId: 'd' }],
  'challenge-response': ['ChallengeResponse', { nonce: 'n' }],
  'token-request': ['TokenRequest', { deviceId: 'd', nonce: 'n', signature: 's' }],
  'token-response': ['TokenResponse', { accessToken: 't', expiresIn: 1800 }],
  presence: ['PresencePublishRequest', {
    level: 'online', detail: 'ready', configuredToolsets: ['docs'], clientVersion: '0.57.0', protocolVersions: [9],
    harnesses: [harness], runtimeUnavailable: [unavailable],
  }],
  'poll-query': ['EventsPollQuery', { afterSeq: 1, cursor: 0 }],
  'poll-response': ['EventsPollResponse', { events: [{ any: 1 }, 'text', null], cursor: -1, ingress }],
  'send-request': ['MessagesSendRequest', { messages: [{ v: 9, id: uuid, type: 'anything' }] }],
  'send-response': ['MessagesSendResponse', { accepted: 1, rejected: 1, ingress, outcomes: [{ id: uuid, outcome: 'rejected', reason: 'not_permitted' }] }],
  'blob-request': ['CreateBlobRequest', { size: 5, contentType: 'text/plain', contentHash: hash }],
  'blob-response': ['CreateBlobResponse', { blobId: 'b', uploadUrl: '/byok/blobs/b/content?sig=s' }],
  'blob-url': ['BlobDownloadUrlResponse', { downloadUrl: '/byok/blobs/b/content?sig=s' }],
  'preparation-completion': ['InputPreparationCompletionRequest', {
    outcome: 'prepared', requestId: uuid, agentRef, profileId: 'profile-1', policyRevision: 'limits-1', receipt: preparationReceiptPackage,
  }],
  'preparation-completion.program': ['InputPreparationCompletionRequest', {
    outcome: 'prepared', requestId: uuid, agentRef, profileId: 'profile-1', policyRevision: 'limits-1', receipt: preparationReceiptProgram,
  }],
  'preparation-completion.rejected': ['InputPreparationCompletionRequest', {
    outcome: 'rejected', requestId: uuid, agentRef, profileId: 'profile-1', policyRevision: 'limits-1', reason: 'scope_denied',
  }],
  'preparation-readback.pending': ['InputPreparationReadback', {
    tenantId: 'tenant-1', deviceId: 'device-1', requestId: uuid, agentRef, profileId: 'profile-1', policyRevision: 'limits-1', status: 'pending',
  }],
  'preparation-readback.prepared': ['InputPreparationReadback', {
    tenantId: 'tenant-1', deviceId: 'device-1', requestId: uuid, agentRef, profileId: 'profile-1', policyRevision: 'limits-1',
    status: 'prepared', receipt: preparationReceiptProgram, completedAt: '2026-01-01T00:00:03.000Z',
  }],
  'preparation-readback.rejected': ['InputPreparationReadback', {
    tenantId: 'tenant-1', deviceId: 'device-1', requestId: uuid, agentRef, profileId: 'profile-1', policyRevision: 'limits-1',
    status: 'rejected', reason: 'observation_drift', completedAt: '2026-01-01T00:00:03.000Z',
  }],
};

// ---------------------------------------------------------------------------
// Edits. A path without a value removes the field.
// ---------------------------------------------------------------------------

type Edit = [path: string] | [path: string, value: unknown];

/** Short forms of large values, so that the file stays small. The Rust test expands them too. */
const repeat = (text: string, count: number) => ({ $repeat: [text, count] });
const fill = (value: unknown, count: number) => ({ $fill: [value, count] });
const nest = (key: string | null, depth: number, leaf: unknown) => ({ $nest: [key, depth, leaf] });

function expand(value: any): any {
  if (value === null || typeof value !== 'object') return value;
  if (Array.isArray(value)) return value.map(expand);
  if (value.$repeat) return value.$repeat[0].repeat(value.$repeat[1]);
  if (value.$fill) return Array.from({ length: value.$fill[1] }, () => expand(value.$fill[0]));
  if (value.$nest) {
    let nested = expand(value.$nest[2]);
    for (let level = 0; level < value.$nest[1]; level += 1) nested = value.$nest[0] === null ? [nested] : { [value.$nest[0]]: nested };
    return nested;
  }
  return Object.fromEntries(Object.entries(value).map(([key, member]) => [key, expand(member)]));
}

function apply(payload: any, edits: readonly Edit[]): any {
  const copy = structuredClone(payload);
  for (const edit of edits) {
    const parts = edit[0].split('.');
    const last = parts.pop()!;
    const parent = parts.reduce((node, part) => node[part], copy);
    if (edit.length === 1) delete parent[last];
    else parent[last] = expand(edit[1]);
  }
  return copy;
}

const rows: object[] = [];
for (const [base, [type, payload]] of Object.entries(bases)) {
  const text = JSON.stringify(payload);
  const outcome = decode(type, text);
  if (!('output' in outcome)) throw new Error(`base ${base} is refused at ${outcome.paths}`);
  if (outcome.output !== text) throw new Error(`base ${base} is not in schema order:\n${text}\n${outcome.output}`);
  rows.push({ base, type, payload, sweep: sweep(type, payload, text) });
}

/**
 * Removes, nulls and mistypes every field, and adds an unknown one to every object. The result is
 * `refused`, `kept` (the output is the edited input), `dropped` (it is the base) or the output.
 */
function sweep(type: string, payload: any, text: string): [op: string, path: string, result: string][] {
  const found: [string, string, string][] = [];
  // Free-form JSON, which is not walked into.
  const free = /^(events\.\d+\.(input|output)|document|(receipt\.binding\.)?terminalProjection\.schema|payload|projection)$/;
  const run = (op: string, path: string, edits: Edit[]) => {
    const edited = JSON.stringify(apply(payload, edits));
    const outcome = decode(type, edited);
    const result = !('output' in outcome) ? 'refused' : outcome.output === edited ? 'kept' : outcome.output === text ? 'dropped' : outcome.output;
    found.push([op, path, result]);
  };
  const walk = (node: any, path: string) => {
    if (node === null || typeof node !== 'object') return;
    const at = (key: string) => (path === '' ? key : `${path}.${key}`);
    if (!Array.isArray(node)) run('add', at('zz'), [[at('zz'), 1]]);
    for (const key of Object.keys(node)) {
      if (!Array.isArray(node)) run('remove', at(key), [[at(key)]]);
      run('null', at(key), [[at(key), null]]);
      if (free.test(at(key))) continue;
      run('mistype', at(key), [[at(key), typeof node[key] === 'string' ? 7 : 'x']]);
      walk(node[key], at(key));
    }
  };
  walk(payload, '');
  return found;
}

/** `rule` names the variant of the Rust `Rule`; `at` is the path of the refused value. */
function refuse(id: string, base: string, rule: string, at: string, ...edits: Edit[]): void {
  const [type, payload] = bases[base]!;
  const outcome = decode(type, JSON.stringify(apply(payload, edits)));
  if ('output' in outcome) throw new Error(`${id} is accepted as ${outcome.output.slice(0, 200)}`);
  // A union may report only the value that no branch accepts, which is above or below the exact field.
  // For a known failure class it reports only that the open branch refuses the class.
  const near = (path: string) => path !== '' && (path === at || path.startsWith(`${at}.`) || at.startsWith(`${path}.`))
    || path === 'failure.class' && at.startsWith('failure.');
  if (at !== '' && !outcome.paths.some(near)) throw new Error(`${id} is refused at ${outcome.paths}, not at ${at}`);
  rows.push({ id, base, edits, refused: rule, at });
}

function accept(id: string, base: string, ...edits: Edit[]): void {
  const [type, payload] = bases[base]!;
  const edited = JSON.stringify(apply(payload, edits));
  const outcome = decode(type, edited);
  if (!('output' in outcome)) throw new Error(`${id} is refused at ${outcome.paths}`);
  rows.push({ id, base, edits, output: outcome.output === edited ? 'kept' : JSON.parse(outcome.output) });
}

/** TypeScript accepts this and the Rust codec refuses it on purpose. README.md gives the reasons. */
function stricter(id: string, base: string, rule: string, ...edits: Edit[]): void {
  const [type, payload] = bases[base]!;
  stricterText(id, type, JSON.stringify(apply(payload, edits)), rule);
}

/** The same for input that JSON.stringify never writes. */
function stricterText(id: string, type: string, payload: string, rule: string): void {
  const outcome = decode(type, payload);
  if (!('output' in outcome)) throw new Error(`${id} is refused at ${outcome.paths}, so it is no difference`);
  rows.push({ id, type, text: payload, refused: rule, typescript: 'accepted' });
}

/** For input that JSON.stringify never writes. */
function text(id: string, type: string, payload: string, rule?: string): void {
  const outcome = decode(type, payload);
  if (('output' in outcome) !== (rule === undefined)) throw new Error(`${id}: ${JSON.stringify(outcome)}`);
  rows.push('output' in outcome ? { id, type, text: payload, output: outcome.output } : { id, type, text: payload, refused: rule });
}

/** The longest legal value and one more. */
function longest(id: string, base: string, path: string, count: number, rule = 'Length', unit = 'a'): void {
  accept(`${id}.longest`, base, [path, repeat(unit, count)]);
  refuse(`${id}.too-long`, base, rule, path, [path, repeat(unit, count + 1)]);
}

function refuseEach(id: string, base: string, rule: string, path: string, values: Record<string, unknown>): void {
  for (const [name, value] of Object.entries(values)) refuse(`${id}.${name}`, base, rule, path, [path, value]);
}

// ---------------------------------------------------------------------------
// messages-common.ts
// ---------------------------------------------------------------------------

refuse('agent-id.empty', 'claim', 'Length', 'agentRef.agentId', ['agentRef.agentId', '']);
longest('agent-id', 'claim', 'agentRef.agentId', 160);
// 54 characters of 3 bytes are 162 bytes.
accept('agent-id.bytes', 'claim', ['agentRef.agentId', repeat('\u4e2d', 53)]);
refuse('agent-id.too-many-bytes', 'claim', 'Bytes', 'agentRef.agentId', ['agentRef.agentId', repeat('\u4e2d', 54)]);
refuseEach('agent-id', 'claim', 'Format', 'agentRef.agentId', {
  control: 'a\u0001b', delete: 'a\u007fb', slash: 'a/b', backslash: 'a\\b', colon: 'a:b', wildcard: 'a*', dot: '.', 'dot-dot': '..',
  'trailing-dot': 'a.', 'trailing-space': 'a ', device: 'CoN', 'device-extension': 'nul.txt', 'device-number': 'Lpt9.log',
});
accept('agent-id.device-prefix', 'claim', ['agentRef.agentId', 'com0']);
accept('agent-id.device-line-separator', 'claim', ['agentRef.agentId', 'con.a\u2028b']);
accept('agent-id.c1-control', 'claim', ['agentRef.agentId', 'a\u0085b']);
refuse('profile-revision.empty', 'claim', 'Length', 'agentRef.profileRevision', ['agentRef.profileRevision', '']);
refuse('profile-revision.too-many-bytes', 'claim', 'Bytes', 'agentRef.profileRevision', ['agentRef.profileRevision', repeat('\u4e2d', 54)]);
refuse('profile-revision.control', 'claim', 'Format', 'agentRef.profileRevision', ['agentRef.profileRevision', 'a\nb']);
accept('profile-revision.any-path', 'claim', ['agentRef.profileRevision', '../a.']);
longest('harness-id', 'claim', 'executor.id', 128);
refuse('harness-id.empty', 'claim', 'Length', 'executor.id', ['executor.id', '']);
refuseEach('harness-id', 'claim', 'Format', 'executor.id', { digit: '1a', upper: 'Pi', 'double-separator': 'a--b', trailing: 'a-', newline: 'pi\n' });
longest('toolset-id', 'offer', 'requiredToolsets.0', 128);
refuse('toolset-id.format', 'offer', 'Format', 'requiredToolsets.0', ['requiredToolsets.0', 'Docs']);
accept('toolset-id.digit', 'offer', ['requiredToolsets.0', '1docs']);
longest('skill-id', 'offer', 'requiredSkills.0', 128);
refuse('skill-id.format', 'offer', 'Format', 'requiredSkills.0', ['requiredSkills.0', 'a b']);
const ids = (count: number) => Array.from({ length: count }, (_, index) => `t${index}`);
accept('toolsets.most', 'offer', ['requiredToolsets', ids(17)]);
refuse('toolsets.too-many', 'offer', 'Items', 'requiredToolsets', ['requiredToolsets', ids(18)]);
refuse('toolsets.none', 'offer', 'Items', 'requiredToolsets', ['requiredToolsets', []]);
refuse('toolsets.duplicate', 'offer', 'Duplicate', 'requiredToolsets.2', ['requiredToolsets', ['a', 'b', 'a']]);
accept('skills.most', 'offer', ['requiredSkills', ids(16)]);
refuse('skills.too-many', 'offer', 'Items', 'requiredSkills', ['requiredSkills', ids(17)]);
refuse('skills.none', 'offer', 'Items', 'requiredSkills', ['requiredSkills', []]);
refuse('skills.duplicate', 'offer', 'Duplicate', 'requiredSkills.1', ['requiredSkills', ['a', 'a']]);
const image = { blob, mediaType: 'image/gif' };
accept('images.most', 'steer', ['images', fill(image, 16)]);
refuse('images.too-many', 'steer', 'Items', 'images', ['images', fill(image, 17)]);
refuse('images.none', 'steer', 'Items', 'images', ['images', []]);
refuse('images.media-type', 'steer', 'Vocabulary', 'images.0.mediaType', ['images.0.mediaType', 'image/svg+xml']);
refuse('runtime-id.unknown', 'complete', 'Vocabulary', 'usage.runtime', ['usage.runtime', 'grok']);

// blob.ts
refuseEach('blob.hash', 'artifact', 'Format', 'blobRef.contentHash', {
  upper: `sha256:${'A'.repeat(64)}`, short: `sha256:${'a'.repeat(63)}`, prefix: `sha512:${'a'.repeat(64)}`, newline: `${hash}\n`,
});
refuseEach('blob.size', 'artifact', 'Integer', 'blobRef.size', { negative: -1, fraction: 1.5, unsafe: 2 ** 53 });
accept('blob.size.largest', 'artifact', ['blobRef.size', 2 ** 53 - 1]);

// ---------------------------------------------------------------------------
// messages-task-offer.ts
// ---------------------------------------------------------------------------

longest('effort', 'offer', 'target.effort', 64);
refuse('effort.empty', 'offer', 'Length', 'target.effort', ['target.effort', '']);
refuseEach('effort', 'offer', 'Format', 'target.effort', { space: 'very high', unicode: 'hoch\u00e4' });
longest('service-tier', 'offer', 'target.serviceTier', 64);
refuse('service-tier.space', 'offer', 'Format', 'target.serviceTier', ['target.serviceTier', 'a b']);
refuse('model-id.empty', 'offer', 'Length', 'target.selection.modelId', ['target.selection.modelId', '']);
longest('model-id', 'offer', 'target.selection.modelId', 160);
// One character outside the BMP is two UTF-16 units and counts once.
longest('model-id.astral', 'offer', 'target.selection.modelId', 160, 'Length', '\u{1f600}');
refuse('mime.short-astral', 'offer', 'Length', 'egressPolicy.transfers.workspace.allowedMimeTypes.0', ['egressPolicy.transfers.workspace.allowedMimeTypes.0', '\u{1f600}']);
refuseEach('model-id', 'offer', 'Format', 'target.selection.modelId', { nul: 'a\u0000', cr: 'a\rb', newline: 'a\nb' });
accept('model-id.tab', 'offer', ['target.selection.modelId', 'a\tb']);
refuse('subscription.model', 'offer.sealed', 'Missing', 'target.selection.modelId', ['target.selection.modelId']);
refuse('byok.provider', 'offer.prepared', 'Format', 'target.selection.providerId', ['target.selection.providerId', 'Open AI']);
refuse('selection.mode', 'offer', 'Vocabulary', 'target.selection.mode', ['target.selection', { mode: 'cloud' }]);
refuse('selection.other-field', 'offer', 'UnknownField', 'target.selection.modelId', ['target.selection', { mode: 'device-default', modelId: 'm' }]);
refuse('target.lane', 'offer', 'Vocabulary', 'target.lane', ['target', { lane: 'cloud' }]);
refuse('target.auto-field', 'offer', 'UnknownField', 'target.harnessId', ['target', { lane: 'auto', harnessId: 'pi' }]);
refuse('target.fallback', 'offer', 'Relation', 'target.serviceTierFallback', ['target.serviceTier']);
refuse('target.account', 'offer', 'Format', 'target.account', ['target.account', 'default']);
refuse('session.mode', 'offer', 'Vocabulary', 'session.mode', ['session', { mode: 'latest' }]);
refuse('session.fresh-ref', 'offer.reader', 'UnknownField', 'session.sessionRef', ['session.sessionRef', 's']);
refuse('session.empty', 'offer', 'Length', 'session.sessionRef', ['session.sessionRef', '']);
longest('session', 'offer', 'session.sessionRef', 512);
refuse('native-sessions.order', 'offer.reader', 'Relation', 'nativeSessions', ['nativeSessions', { fromMs: 2, toMs: 1 }]);
refuse('native-sessions.fraction', 'offer.reader', 'Integer', 'nativeSessions.fromMs', ['nativeSessions.fromMs', 0.5]);
accept('native-sessions.instant', 'offer.reader', ['nativeSessions', { fromMs: 2, toMs: 2 }]);
refuse('limits.zero', 'offer', 'Integer', 'limits.maxDurationMs', ['limits.maxDurationMs', 0]);
refuse('instruction.extra', 'offer.reader', 'UnknownField', 'instruction.priority', ['instruction.priority', 1]);
refuse('instruction.kind', 'offer', 'Type', 'instruction', ['instruction', ['a']]);
refuse('agent-memory.unknown', 'offer', 'Vocabulary', 'agentMemory', ['agentMemory', 'write']);
refuse('coordinator.false', 'offer', 'Vocabulary', 'coordinator', ['coordinator', false]);

refuse('offer.instruction', 'offer', 'Relation', 'instruction', ['instruction']);
refuse('offer.coordinator-reader', 'offer.reader', 'Relation', 'coordinator', ['coordinator', true], ['nativeSessions']);
refuse('offer.coordinator-native', 'offer.reader', 'Relation', 'coordinator', ['coordinator', true], ['homeAccess']);
refuse('offer.coordinator-prepared', 'offer.prepared', 'Relation', 'coordinator', ['coordinator', true]);
refuse('offer.fresh-egress', 'offer.reader', 'Relation', 'egressPolicy', ['egressPolicy']);
refuse('offer.message-egress', 'offer', 'Relation', 'messageEgress', ['egressPolicy']);
accept('offer.resume-without-egress', 'offer', ['egressPolicy'], ['messageEgress']);
refuse('prepared.instruction', 'offer.prepared', 'Relation', 'instruction', ['instruction', 'x']);
refuse('prepared.images', 'offer.prepared', 'Relation', 'images', ['images', [image]]);
refuse('prepared.skills', 'offer.prepared', 'Relation', 'requiredSkills', ['requiredSkills', ['a']]);
refuse('prepared.resume', 'offer.prepared', 'Relation', 'session', ['session', { mode: 'resume', sessionRef: 's' }]);
refuse('prepared.memory', 'offer.prepared', 'Relation', 'agentMemory', ['agentMemory', 'read-if-admitted']);
refuse('prepared.no-memory', 'offer.prepared', 'Relation', 'agentMemory', ['agentMemory']);
refuse('prepared.egress', 'offer.prepared', 'Relation', 'egressPolicy', ['egressPolicy']);
refuse('offer.plain-sealed', 'offer', 'UnknownField', 'sealed', ['sealed', input]);
refuse('offer.plain-routine', 'offer.reader', 'UnknownField', 'routineRef', ['routineRef', { routineId: 'r', definitionVersion: 0, notAfter: '2026-01-01T00:00:00.000Z' }]);
refuse('offer.sealed-coordinator', 'offer.sealed-output', 'UnknownField', 'coordinator', ['coordinator', true]);

// input-preparation.ts
for (const field of ['reference', 'requestDigest', 'artifactDigest']) {
  refuse(`preparation.${field}.empty`, 'offer.prepared', 'Length', `preparation.${field}`, [`preparation.${field}`, '']);
  refuse(`preparation.${field}.control`, 'offer.prepared', 'Format', `preparation.${field}`, [`preparation.${field}`, 'a\u001f']);
}
longest('preparation.reference', 'offer.prepared', 'preparation.reference', 512);

// provider-profile-binding.ts
const profile = 'target.selection.providerProfile';
longest('provider-profile.ref', 'offer', `${profile}.profileRef`, 64);
refuseEach('provider-profile.ref', 'offer', 'Format', `${profile}.profileRef`, { dot: 'a.b', upper: 'A' });
refuseEach('provider-profile.revision', 'offer', 'Format', `${profile}.profileRevision`, { 'leading-zero': '01', digits: '1'.repeat(21), empty: '' });
accept('provider-profile.revision.zero', 'offer', [`${profile}.profileRevision`, '0']);
accept('provider-profile.revision.largest', 'offer', [`${profile}.profileRevision`, '9'.repeat(20)]);
refuse('provider-profile.hash', 'offer', 'Format', `${profile}.profileHash`, [`${profile}.profileHash`, 'a'.repeat(64)]);
refuse('provider-profile.duplicate', 'offer', 'Duplicate', `${profile}.requiredCapabilities.1`, [`${profile}.requiredCapabilities`, ['image-input', 'image-input']]);
refuse('provider-profile.too-many', 'offer', 'Items', `${profile}.requiredCapabilities`, [`${profile}.requiredCapabilities`, fill('image-input', 9)]);
refuse('provider-profile.capability', 'offer', 'Vocabulary', `${profile}.requiredCapabilities.0`, [`${profile}.requiredCapabilities`, ['audio']]);

// agent-egress.ts
refuse('egress.revision.empty', 'offer', 'Length', 'egressPolicy.policyRevision', ['egressPolicy.policyRevision', '']);
longest('egress.revision', 'offer', 'egressPolicy.policyRevision', 160);
refuse('egress.revision.control', 'offer', 'Format', 'egressPolicy.policyRevision', ['egressPolicy.policyRevision', 'a\tb']);
refuse('egress.limit.zero', 'offer', 'Integer', 'egressPolicy.activity.maxCoalesceMs', ['egressPolicy.activity.maxCoalesceMs', 0]);
accept('egress.limit.largest', 'offer', ['egressPolicy.activity.maxEventBytes', 2147483647]);
refuse('egress.limit.too-large', 'offer', 'Integer', 'egressPolicy.reliable.maxPendingBytesPerTenant', ['egressPolicy.reliable.maxPendingBytesPerTenant', 2147483648]);
refuse('egress.delivery', 'offer', 'Vocabulary', 'egressPolicy.activity.delivery', ['egressPolicy.activity.delivery', 'reliable']);
refuse('egress.transfer', 'offer', 'Vocabulary', 'egressPolicy.transfers.transcript', ['egressPolicy.transfers.transcript', 'enabled']);
const mime = 'egressPolicy.transfers.workspace.allowedMimeTypes';
refuse('mime.none', 'offer', 'Items', mime, [mime, []]);
accept('mime.most', 'offer', [mime, fill('a/b', 32)]);
refuse('mime.too-many', 'offer', 'Items', mime, [mime, fill('a/b', 33)]);
refuse('mime.short', 'offer', 'Length', `${mime}.0`, [`${mime}.0`, 'a/']);
refuse('mime.long', 'offer', 'Length', `${mime}.0`, [`${mime}.0`, `a/${'b'.repeat(254)}`]);
refuseEach('mime', 'offer', 'Format', `${mime}.0`, { wildcard: 'text/*', 'two-slashes': 'a/b/c', 'no-slash': 'text', parameter: 'a/b;c=d' });
accept('mime.upper', 'offer', [`${mime}.0`, 'Text/PLAIN']);
accept('mime.folded', 'offer', [`${mime}.0`, 'te\u017ft/\u212a']);
refuse('message.contract', 'offer', 'Format', 'messageEgress.contract', ['messageEgress.contract', '-a']);
longest('message.contract', 'offer', 'messageEgress.contract', 160);
accept('message.contract.symbols', 'offer', ['messageEgress.contract', 'A.b_c:d/e-']);
refuse('message.content-type', 'offer', 'Vocabulary', 'messageEgress.contentType', ['messageEgress.contentType', 'text/html']);
accept('message.largest', 'offer', ['messageEgress.maxBytes', 262144]);
refuse('message.too-large', 'offer', 'Integer', 'messageEgress.maxBytes', ['messageEgress.maxBytes', 262145]);
refuse('message.mode', 'offer', 'Vocabulary', 'messageEgress.mode', ['messageEgress.mode', 'optional']);

// terminal-projection.ts and result-schema.ts
longest('projection.contract', 'offer', 'terminalProjection.contract', 128);
refuse('projection.contract.format', 'offer', 'Format', 'terminalProjection.contract', ['terminalProjection.contract', 'Report']);
refuse('projection.none-schema', 'offer.reader', 'UnknownField', 'terminalProjection.schema', ['terminalProjection.schema', schema]);
const at = 'terminalProjection.schema';
const property = (member: unknown) => ({ type: 'object', properties: { a: member } });
const schemas: Record<string, unknown> = {
  scalar: true, 'root-type': { type: 'string' }, 'root-type-list': { type: ['object'] }, 'no-root-type': { oneOf: [{ type: 'object' }] },
  keyword: { type: 'object', $ref: '#' }, proto: JSON.parse('{"type":"object","__proto__":{}}'), 'nested-keyword': property({ pattern: 'a' }),
  'type-name': property({ type: 'date' }), 'type-empty': property({ type: [] }), 'type-duplicate': property({ type: ['string', 'string'] }),
  'type-kind': property({ type: 1 }), properties: { type: 'object', properties: [] }, 'property-kind': property(true),
  required: { type: 'object', required: 'a' }, 'required-kind': { type: 'object', required: [1] }, 'required-duplicate': { type: 'object', required: ['a', 'a'] },
  additional: { type: 'object', additionalProperties: true }, items: property({ items: [] }), 'items-keyword': property({ items: { format: 'x' } }),
  enum: property({ enum: [] }), 'enum-kind': property({ enum: 'a' }), 'one-of-empty': { type: 'object', oneOf: [] }, 'one-of-kind': { type: 'object', oneOf: [1] },
  'min-length': property({ minLength: -1 }), 'max-length': property({ maxLength: 1.5 }), 'min-items': property({ minItems: '1' }), 'max-items': property({ maxItems: 2 ** 53 }),
  minimum: property({ minimum: '1' }), maximum: property({ maximum: null }), description: { type: 'object', description: 1 },
  'too-many-levels': { type: 'object', items: nest('items', 32, {}) },
};
for (const [name, value] of Object.entries(schemas)) refuse(`schema.${name}`, 'offer', 'ResultSchema', at, [at, value]);
accept('schema.required-empty', 'offer', [at, { type: 'object', required: [] }]);
accept('schema.one-of', 'offer', [at, { oneOf: [{ const: { $ref: 1 } }], type: 'object', description: 'd' }]);
accept('schema.numbers', 'offer', [at, property({ minimum: -1.5, maximum: 1e30, enum: [null], maxItems: 0 })]);
accept('schema.most-levels', 'offer', [at, { type: 'object', items: nest('items', 31, {}) }]);
// The limit of 130 levels for the whole payload finds this one before the limit of the schema does.
refuse('schema.json-too-deep', 'offer', 'Json', '', [at, { type: 'object', const: nest(null, 128, 1) }]);
accept('schema.json-deepest', 'offer', [at, { type: 'object', const: nest(null, 127, 1) }]);
// {"type":"object","description":""} is 34 bytes.
accept('schema.largest', 'offer', [at, { type: 'object', description: repeat('a', 32768 - 34) }]);
refuse('schema.too-large', 'offer', 'Bytes', at, [at, { type: 'object', description: repeat('a', 32769 - 34) }]);

// ---------------------------------------------------------------------------
// sealed-payload.ts
// ---------------------------------------------------------------------------

refuse('sealed.version', 'steer.sealed', 'Integer', 'sealed.v', ['sealed.v', 1]);
refuse('sealed.suite', 'steer.sealed', 'Vocabulary', 'sealed.suite', ['sealed.suite', 'byok-sealed-v2']);
refuse('sealed.input-category', 'steer.sealed', 'Vocabulary', 'sealed.category', ['sealed.category', 'task-output']);
refuse('sealed.output-category', 'progress.sealed', 'Vocabulary', 'sealed.category', ['sealed.category', 'task-input']);
refuse('sealed.scope-id', 'steer.sealed', 'Format', 'sealed.scope.id', ['sealed.scope.id', '']);
refuse('sealed.epoch', 'steer.sealed', 'Integer', 'sealed.scope.epoch', ['sealed.scope.epoch', 0]);
refuseEach('sealed.key-id', 'steer.sealed', 'Format', 'sealed.scope.keyId', { short: 'k'.repeat(21), symbol: `${'k'.repeat(21)}+` });
refuse('sealed.chain-seq', 'steer.sealed', 'Integer', 'sealed.chainHead.seq', ['sealed.chainHead.seq', 0]);
refuse('sealed.chain-hash', 'steer.sealed', 'Format', 'sealed.chainHead.hash', ['sealed.chainHead.hash', 'x']);
refuse('sealed.sender', 'steer.sealed', 'Format', 'sealed.sender', ['sealed.sender', 's'.repeat(44)]);
refuseEach('sealed.salt', 'steer.sealed', 'Format', 'sealed.salt', { short: 'A'.repeat(42), 'tail-bits': `${'A'.repeat(42)}B`, padding: `${'A'.repeat(43)}=` });
refuse('sealed.nonce', 'steer.sealed', 'Format', 'sealed.nonce', ['sealed.nonce', 'A'.repeat(15)]);
refuse('sealed.mac', 'steer.sealed', 'Format', 'sealed.contentMac', ['sealed.contentMac', hash]);
refuseEach('sealed.sig', 'steer.sealed', 'Format', 'sealed.sig', { short: 'A'.repeat(85), long: 'A'.repeat(87), 'tail-bits': `${'A'.repeat(85)}B`, padding: `${'A'.repeat(86)}=` });
refuseEach('sealed.padded', 'steer.sealed', 'Format', 'sealed.paddedLength', { small: 128, unaligned: 300, padme: 16640, large: 2228224 });
refuse('sealed.padded.zero', 'steer.sealed', 'Integer', 'sealed.paddedLength', ['sealed.paddedLength', 0]);
const padded = (length: number): Edit[] => [['sealed.paddedLength', length], ['sealed.ciphertextRef.size', length + 16]];
accept('sealed.padded.padme-legal', 'artifact.sealed', ...padded(278528));
accept('sealed.padded.largest', 'artifact.sealed', ...padded(2162688));
refuse('sealed.padded.padme-step', 'artifact.sealed', 'Format', 'sealed.paddedLength', ...padded(270336 + 4096));
accept('sealed.inline.longest', 'steer.sealed', ['sealed.paddedLength', 262144], ['sealed.ciphertext', repeat('A', 349547)]);
refuse('sealed.inline.none', 'steer.sealed', 'Relation', 'sealed', ['sealed.ciphertext']);
refuse('sealed.inline.length', 'steer.sealed', 'Relation', 'sealed.ciphertext', ['sealed.ciphertext', 'A'.repeat(362)]);
refuse('sealed.inline.alphabet', 'steer.sealed', 'Relation', 'sealed.ciphertext', ['sealed.ciphertext', '+'.repeat(363)]);
const { size: _size, ...ciphertextRef } = sealedBlob.ciphertextRef;
refuse('sealed.inline.blob', 'steer.sealed', 'Relation', 'sealed.ciphertext', ['sealed.ciphertext'], ['sealed.ciphertextRef', { ...ciphertextRef, size: 272 }]);
refuse('sealed.both', 'artifact.sealed', 'Relation', 'sealed', ['sealed.ciphertext', 'AAAA']);
refuse('sealed.blob.none', 'artifact.sealed', 'Relation', 'sealed', ['sealed.ciphertextRef']);
refuse('sealed.blob.inline', 'artifact.sealed', 'Relation', 'sealed.ciphertextRef', ['sealed.ciphertextRef'], ['sealed.ciphertext', 'AAAA']);
refuse('sealed.blob.size', 'artifact.sealed', 'Relation', 'sealed.ciphertextRef.size', ['sealed.ciphertextRef.size', 270336]);
refuse('sealed.blob.url', 'artifact.sealed', 'UnknownField', 'sealed.ciphertextRef.url', ['sealed.ciphertextRef.url', 'https://blob.example/b']);

refuse('sealing.scope-id', 'offer.sealed', 'Format', 'sealing.scopeId', ['sealing.scopeId', '']);
refuse('sealing.epoch', 'offer.sealed', 'Integer', 'sealing.epoch', ['sealing.epoch', -1]);
refuse('sealing.none', 'offer.sealed-output', 'Items', 'sealing.categories', ['sealing.categories', []]);
refuse('sealing.unknown', 'offer.sealed-output', 'Vocabulary', 'sealing.categories.0', ['sealing.categories', ['draft']]);
refuse('sealing.order', 'offer.sealed', 'Relation', 'sealing.categories', ['sealing.categories', ['task-output', 'task-input']]);
refuse('sealing.duplicate', 'offer.sealed-output', 'Relation', 'sealing.categories', ['sealing.categories', ['task-output', 'task-output']]);
refuse('sealing.memory', 'offer.sealed', 'Relation', 'sealing.categories', ['sealing.categories', ['task-input', 'memory-projection']]);
refuse('routine.id', 'offer.sealed', 'Format', 'routineRef.routineId', ['routineRef.routineId', '']);
refuse('routine.version', 'offer.sealed', 'Type', 'routineRef.definitionVersion', ['routineRef.definitionVersion', '4']);
refuseEach('routine.not-after', 'offer.sealed', 'Format', 'routineRef.notAfter', {
  'no-milliseconds': '2026-01-01T00:00:00Z', offset: '2026-01-01T00:00:00.000+00:00', date: '2026-02-30T00:00:00.000Z', midnight: '2026-01-01T24:00:00.000Z',
});
accept('routine.not-after.leap', 'offer.sealed', ['routineRef.notAfter', '2024-02-29T00:00:00.000Z']);
refuse('sealed-offer.routine-resume', 'offer.sealed', 'Relation', 'routineRef', ['session', { mode: 'resume', sessionRef: 's' }]);
refuse('sealed-offer.preparation', 'offer.sealed', 'Relation', 'preparation', ['preparation', { reference: 'r', requestDigest: 'd' }]);
refuse('sealed-offer.fresh-egress', 'offer.sealed', 'Relation', 'egressPolicy', ['egressPolicy']);
refuse('sealed-offer.no-sealed', 'offer.sealed', 'Relation', 'sealed', ['sealed']);
refuse('sealed-offer.instruction', 'offer.sealed', 'Relation', 'instruction', ['instruction', 'x']);
refuse('sealed-offer.images', 'offer.sealed', 'Relation', 'images', ['images', [image]]);
refuse('sealed-offer.scope', 'offer.sealed', 'Relation', 'sealed.scope', ['sealing.scopeId', 'other']);
refuse('sealed-offer.epoch', 'offer.sealed', 'Relation', 'sealed.scope', ['sealing.epoch', 4]);
refuse('sealed-output.instruction', 'offer.sealed-output', 'Relation', 'instruction', ['instruction']);
refuse('sealed-output.sealed', 'offer.sealed-output', 'Relation', 'sealed', ['sealed', input]);
refuse('sealed-output.routine', 'offer.sealed', 'Relation', 'routineRef', ['sealing.categories', ['task-output']], ['sealed'], ['instruction', 'x']);

// ---------------------------------------------------------------------------
// messages-task-lifecycle.ts
// ---------------------------------------------------------------------------

refuse('approve.empty', 'approve', 'Format', 'approvalId', ['approvalId', '']);
refuse('reject.empty', 'reject', 'Format', 'approvalId', ['approvalId', '']);
refuse('await.empty', 'await', 'Format', 'approvalId', ['approvalId', '']);
refuse('await.sealed-empty', 'await.sealed', 'Format', 'approvalId', ['approvalId', '']);
longest('steer.text', 'steer', 'text', 65536, 'Bytes');
refuse('steer.text.utf8', 'steer', 'Bytes', 'text', ['text', repeat('\u4e2d', 21846)]);
refuse('steer.id', 'steer.sealed', 'Format', 'steerId', ['steerId', 'steer-1']);
for (const base of ['steer', 'decline', 'progress', 'artifact', 'await', 'complete', 'fail', 'cancelled']) {
  refuse(`${base}.sealing`, base, 'UnknownField', 'sealing', ['sealing', { scopeId: 's', epoch: 1, categories: ['task-output'] }]);
}
refuse('uuid.version', 'steer-refused', 'Format', 'steerMessageId', ['steerMessageId', '10000000-0000-0000-8000-000000000001']);
refuse('uuid.variant', 'steer-refused', 'Format', 'steerMessageId', ['steerMessageId', '10000000-0000-4000-0000-000000000001']);
accept('uuid.nil', 'steer-refused', ['steerMessageId', '00000000-0000-0000-0000-000000000000']);
accept('uuid.upper', 'steer-refused', ['steerMessageId', 'ABCDEFAB-0000-7000-B000-000000000001']);
for (const field of Object.keys(admission)) {
  accept(`admission.${field}.longest`, 'claim', [`admission.${field}`, 604800000]);
  refuse(`admission.${field}.too-long`, 'claim', 'Integer', `admission.${field}`, [`admission.${field}`, 604800001]);
}
refuse('admission.negative', 'claim', 'Integer', 'admission.totalMs', ['admission.totalMs', -1]);
accept('decline.unknown-code', 'decline', ['code', 'gpu_missing-2']);
refuseEach('decline.code', 'decline', 'Format', 'code', { upper: 'Busy', digit: '1a', empty: '', long: 'a'.repeat(65), space: 'a b' });
accept('decline.code.longest', 'decline', ['code', 'a'.repeat(64)]);
accept('decline.unknown-cause', 'decline', ['runtimeUnavailable', { cause: 'gpu_missing' }]);
refuse('decline.cause', 'decline', 'Format', 'runtimeUnavailable.cause', ['runtimeUnavailable', { cause: 'Not Installed' }]);
refuse('decline.environment-code', 'decline', 'Relation', 'runtimeUnavailable', ['runtimeUnavailable.cause', 'not_installed']);
refuse('decline.environment-token', 'decline', 'Format', 'runtimeUnavailable.code', ['runtimeUnavailable.code', 'A']);
for (const code of ['reader_session_unavailable', 'coordinator_unsupported']) {
  accept(`decline.${code}`, 'decline', ['code', code], ['retryable', false]);
  refuse(`decline.${code}.retryable`, 'decline', 'Relation', '', ['code', code]);
  refuse(`decline.sealed.${code}.retryable`, 'decline.sealed', 'Relation', '', ['code', code]);
}
for (const code of ['sealed_key_unavailable', 'sealed_open_failed', 'sealed_content_mac_mismatch', 'sealing_policy_mismatch', 'native_sessions_unsupported']) {
  accept(`decline.${code}`, 'decline', ['code', code], ['reason', code], ['retryable']);
  refuse(`decline.${code}.reason`, 'decline', 'Relation', '', ['code', code], ['retryable']);
  refuse(`decline.${code}.retryable`, 'decline', 'Relation', '', ['code', code], ['reason', code]);
  refuse(`decline.sealed.${code}`, 'decline.sealed', 'Relation', 'code', ['code', code], ['retryable']);
}
accept('decline.sealed.unknown-code', 'decline.sealed', ['code', 'gpu_missing']);
longest('artifact.inline', 'artifact', 'inline', 65536, 'Bytes');
refuse('artifact.id', 'artifact.sealed', 'Format', 'artifactId', ['artifactId', 'a']);
refuse('artifact.sealed-inline', 'artifact.sealed', 'UnknownField', 'inline', ['inline', 'x']);
refuse('progress.seq', 'progress', 'Integer', 'seq', ['seq', 1.5]);
refuse('progress.seq.unsafe', 'progress', 'Integer', 'seq', ['seq', -(2 ** 53)]);
refuse('progress.sealed-events', 'progress.sealed', 'UnknownField', 'events', ['events', []]);
refuse('approval-resolved.decision', 'approval-resolved', 'Vocabulary', 'decision', ['decision', 'defer']);
refuse('approval-resolved.by', 'approval-resolved', 'Vocabulary', 'resolvedBy', ['resolvedBy', 'host']);
refuseEach('approval-resolved.at', 'approval-resolved', 'Format', 'at', {
  local: '2026-01-01T00:00:00', 'no-seconds': '2026-01-01T00:00Z', 'offset-colon': '2026-01-01T00:00:00+0800', 'offset-hours': '2026-01-01T00:00:00+24:00',
  'leap-second': '2026-06-30T23:59:60Z', date: '2025-02-29T00:00:00Z', lower: '2026-01-01t00:00:00z', space: '2026-01-01 00:00:00Z',
});
accept('approval-resolved.at.fraction', 'approval-resolved', ['at', '2026-01-01T00:00:00.123456789-23:59']);
accept('steer-refused.unknown', 'steer-refused', ['reason', 'runtime_busy']);
refuse('steer-refused.reason', 'steer-refused', 'Format', 'reason', ['reason', 'Runtime busy']);

// ---------------------------------------------------------------------------
// agent-event.ts
// ---------------------------------------------------------------------------

const event = (value: unknown): Edit => ['events', [value]];
accept('event.unknown', 'progress', event({ z: 1, 10: 'b', type: 'thought', 9: 'a', nested: { b: 1, a: null } }));
refuse('event.no-type', 'progress', 'Missing', 'events.0.type', event({ text: 'a' }));
refuse('event.type-kind', 'progress', 'Type', 'events.0.type', event({ type: 1 }));
refuse('event.kind', 'progress', 'Type', 'events.0', event('turn_end'));
refuse('event.malformed-known', 'progress', 'Missing', 'events.0.text', event({ type: 'progress' }));
accept('event.no-input', 'progress', event({ type: 'tool_use', tool: 't' }));
accept('event.strips', 'progress', event({ type: 'turn_end', extra: 1 }));
refuse('event.mcp-server', 'progress', 'Format', 'events.1.mcp.server', ['events.1.mcp.server', '']);
refuse('event.mcp-tool', 'progress', 'Format', 'events.2.mcp.tool', ['events.2.mcp.tool', '']);
refuseEach('event.tool-call-id', 'progress', 'Format', 'events.1.toolCallId', { empty: '', blank: ' \t\u00a0\ufeff\u2028' });
accept('event.tool-call-id.next-line', 'progress', ['events.1.toolCallId', '\u0085']);
refuse('event.path-none', 'progress', 'Items', 'events.0.agentPath', ['events.0.agentPath', []]);
accept('event.path-most', 'progress', ['events.0.agentPath', fill('a', 16)]);
refuse('event.path-too-many', 'progress', 'Items', 'events.7.agentPath', ['events.7.agentPath', fill('a', 17)]);
refuse('event.path-empty', 'progress', 'Length', 'events.0.agentPath.0', ['events.0.agentPath.0', '']);
longest('event.path', 'progress', 'events.0.agentPath.0', 128);
refuse('event.service-tier', 'progress', 'Format', 'events.5.serviceTier', ['events.5.serviceTier', 'a b']);
refuse('event.tokens', 'progress', 'Integer', 'events.9.inputTokens', ['events.9.inputTokens', -1]);
refuse('event.context-window', 'progress', 'Integer', 'events.9.contextWindow', ['events.9.contextWindow', 0]);
refuse('event.context-source', 'progress', 'Vocabulary', 'events.9.contextSource', ['events.9.contextSource', 'guess']);
refuse('event.model-empty', 'progress', 'Length', 'events.9.model', ['events.9.model', '']);
longest('event.model', 'progress', 'events.9.model', 160);
refuse('spill.field', 'progress', 'Vocabulary', 'events.1.spill.field', ['events.1.spill.field', 'error']);
refuse('spill.content-type', 'progress', 'Vocabulary', 'events.1.spill.contentType', ['events.1.spill.contentType', 'text/plain']);
refuse('spill.bytes', 'progress', 'Integer', 'events.1.spill.omittedBytes', ['events.1.spill.omittedBytes', -1]);
refuse('spill.both', 'progress', 'Relation', 'events.1.spill', ['events.1.spill.unstoredReason', 'x']);
refuse('spill.neither', 'progress', 'Relation', 'events.1.spill', ['events.1.spill.blob']);
refuse('spill.reason-empty', 'progress', 'Length', 'events.2.spill.unstoredReason', ['events.2.spill.unstoredReason', '']);
longest('spill.reason', 'progress', 'events.2.spill.unstoredReason', 512);

// ---------------------------------------------------------------------------
// messages-task-terminal.ts and agent-home-projection.ts
// ---------------------------------------------------------------------------

accept('document.null', 'complete', ['document', null]);
accept('document.key-order', 'complete', ['document', { b: 1, 2: 'x', a: 2, 1: 'y' }]);
accept('document.largest', 'complete', ['document', repeat('a', 1048574)]);
refuse('document.too-large', 'complete', 'Bytes', 'document', ['document', repeat('a', 1048575)]);
// One control character is one UTF-8 byte and six bytes as JSON.
refuse('document.escaped', 'complete', 'Bytes', 'document', ['document', repeat('\u0001', 174763)]);
accept('document.deepest', 'complete', ['document', nest(null, 129, 1)]);
stricter('document.too-deep', 'complete', 'Json', ['document', nest(null, 130, 1)]);
stricter('document.surrogate', 'complete', 'Json', ['document', 'cut \ud83d']);
stricter('summary.surrogate', 'complete', 'Json', ['summary', 'cut \ud83d']);
for (const field of ['promptTokens', 'completionTokens', 'cachedInputTokens', 'reasoningTokens']) {
  accept(`usage.${field}.most`, 'complete', [`usage.${field}`, 1000000000]);
  refuse(`usage.${field}.too-many`, 'complete', 'Integer', `usage.${field}`, [`usage.${field}`, 1000000001]);
}
refuse('usage.duration', 'complete', 'Integer', 'usage.durationMs', ['usage.durationMs', 604800001]);
refuse('usage.provider-empty', 'complete', 'Length', 'usage.provider', ['usage.provider', '']);
longest('usage.provider', 'complete', 'usage.provider', 160);
refuse('usage.model-empty', 'complete', 'Length', 'usage.model', ['usage.model', '']);
longest('usage.model', 'complete', 'usage.model', 160);
refuse('usage.client-empty', 'complete', 'Length', 'usage.clientVersion', ['usage.clientVersion', '']);
longest('usage.client', 'complete', 'usage.clientVersion', 128);
refuseEach('usage.reported-at', 'complete', 'Format', 'usage.reportedAt', {
  seconds: '2026-01-02T00:05:00Z', microseconds: '2026-01-02T00:05:00.000000Z', offset: '2026-01-02T00:05:00.000+00:00',
});
refuse('usage.granularity', 'complete', 'Vocabulary', 'usage.stepGranularity', ['usage.stepGranularity', 'call']);
refuse('usage.truncated', 'complete', 'Vocabulary', 'usage.stepsTruncated', ['usage.stepsTruncated', false]);
accept('usage.steps-most', 'complete', ['usage.steps', fill({ scope: 'subagent' }, 256)]);
refuse('usage.steps-too-many', 'complete', 'Items', 'usage.steps', ['usage.steps', fill({ scope: 'root' }, 257)]);
refuse('usage.step-scope', 'complete', 'Vocabulary', 'usage.steps.0.scope', ['usage.steps.0.scope', 'tool']);
refuse('usage.step-tokens', 'complete', 'Integer', 'usage.steps.0.totalTokens', ['usage.steps.0.totalTokens', 1000000001]);
refuse('observation.order', 'complete', 'Relation', 'preparedObservation.maxPromptTokens', ['preparedObservation.maxPromptTokens', 4]);
accept('observation.equal', 'complete', ['preparedObservation.maxPromptTokens', 5]);
refuse('observation.digest', 'complete', 'Length', 'preparedObservation.requestDigest', ['preparedObservation.requestDigest', '']);
refuseEach('home-projection.revision', 'complete', 'Format', 'agentHomeProjection.profileRevision', {
  zero: '0', 'leading-zero': '07', 'too-large': '9223372036854775808', digits: '1'.repeat(20), text: 'r7',
});
accept('home-projection.revision.largest', 'complete', ['agentHomeProjection.profileRevision', '9223372036854775807']);
refuse('home-projection.hash', 'complete', 'Format', 'agentHomeProjection.projectionHash', ['agentHomeProjection.projectionHash', 'a']);
const change = 'agentHomeMemoryChange';
accept('memory-change.unmeasured', 'complete', [change, { outcome: 'unmeasured' }]);
refuse('memory-change.outcome', 'complete', 'Vocabulary', `${change}.outcome`, [change, { outcome: 'changed' }]);
refuse('memory-change.unchanged-paths', 'complete', 'UnknownField', `${change}.paths`, [change, { outcome: 'unchanged', paths: ['a'] }]);
refuse('memory-change.no-paths', 'complete', 'Items', `${change}.paths`, [change, { outcome: 'unattributed', paths: [] }]);
accept('memory-change.most-paths', 'complete', [change, { outcome: 'unattributed', paths: fill('a', 512) }]);
refuse('memory-change.too-many-paths', 'complete', 'Items', `${change}.paths`, [change, { outcome: 'unattributed', paths: fill('a', 513) }]);
refuse('memory-change.empty-path', 'complete', 'Length', `${change}.paths.0`, [`${change}.paths.0`, '']);
longest('memory-change.path', 'complete', `${change}.paths.0`, 1024);
refuse('memory-change.nul', 'complete', 'Format', `${change}.paths.0`, [`${change}.paths.0`, 'a\u0000']);
refuse('resident-memory', 'complete', 'Integer', 'residentMemoryOverLimit.byteCount', ['residentMemoryOverLimit.byteCount', -1]);
for (const field of ['summary', 'finalMessage', 'document', 'artifactRefs', 'preparedObservation']) {
  refuse(`complete.sealed-${field}`, 'complete.sealed', 'UnknownField', field, [field, bases.complete![1][field]]);
}
refuse('fail.sealed-reason', 'fail.sealed', 'UnknownField', 'reason', ['reason', 'r']);
refuse('fail.sealed-observation', 'fail.sealed', 'UnknownField', 'preparedObservation', ['preparedObservation', preparedObservation]);
refuse('cancelled.sealed-reason', 'cancelled.sealed', 'UnknownField', 'reason', ['reason', 'r']);
refuse('recovery.kind', 'fail', 'Vocabulary', 'recovery.kind', ['recovery.kind', 'crash']);
refuse('recovery.offer', 'fail', 'Format', 'recovery.offerId', ['recovery.offerId', 'o']);
for (const name of ['auth', 'unknown', 'agent_memory_snapshot_refused']) accept(`failure.${name}`, 'fail', ['failure', { class: name }]);
accept('failure.unknown-class', 'fail', ['failure', { retryAfter: 3, class: 'gpu_lost', 1: null }]);
refuse('failure.known-extra', 'fail', 'UnknownField', 'failure.scope', ['failure', { class: 'auth', scope: 'model' }]);
refuse('failure.memory-extra', 'fail', 'UnknownField', 'failure.bytes', ['failure', { class: 'agent_memory_snapshot_refused', bytes: 1 }]);
refuse('failure.quota-scope', 'fail', 'Vocabulary', 'failure.scope', ['failure.scope', 'org']);
refuse('failure.quota-reset', 'fail', 'Format', 'failure.resetsAt', ['failure.resetsAt', '2026-01-01T00:00:00+00:00']);
refuse('failure.class', 'fail', 'Format', 'failure.class', ['failure', { class: 'GPU lost' }]);

// ---------------------------------------------------------------------------
// failure-reason.ts
// ---------------------------------------------------------------------------

const pem = 'before\n-----BEGIN RSA PRIVATE KEY-----\n';
const reasons: Record<string, unknown> = {
  authorization: 'Authorization: Bearer abc.def, next',
  'authorization-json': '{"proxy-authorization": "Basic a\\"b", "x": 1}',
  'authorization-bare': 'authorization = bearer',
  bearer: 'sent BEARER abcdefgh12345 now', 'bearer-short': 'bearer abc',
  key: 'ANTHROPIC_API_KEY=abc x-api-key: "d e" \'f\'', 'key-quote': "token='it\\'s secret' tail", 'key-unclosed': 'secret: "open\nnext line',
  'key-dangling': 'secret="abc\\', 'key-redacted': 'token=[redacted]', 'password-file': 'DB_PASSWORD_FILE=/run/x passwd: y',
  'key-long-gap': `key${' '.repeat(17)}=abc`, 'key-ampersand': 'https://a.example/?token=abc&b=1|c',
  'key-folding': 'to\u212aen=abc \u017fecret=abc', 'key-spaces': 'token=a\u00a0b token=c\u0085d token=\ufeffe',
  url: 'postgres://user:pass@host/db https://tok@h', 'url-long': `x://${'a'.repeat(257)}@h`,
  'url-surrogates': `x://${'\u{1f600}'.repeat(128)}@h y://${'\u{1f600}'.repeat(129)}@h`,
  slack: 'xoxb-1234567890-abc xoxb-123', gitlab: `glpat-${'a'.repeat(20)}`, npm: `npm_${'a'.repeat(36)} npm_${'a'.repeat(37)}`, hf: `hf_${'a'.repeat(30)} hf_${'a'.repeat(30)}_`,
  provider: `sk-${'a'.repeat(16)} xai-${'b'.repeat(16)} AIza${'c'.repeat(30)}`, github: `ghp_${'a'.repeat(20)} github_pat_${'b'.repeat(20)}`,
  aws: `AKIA${'A'.repeat(16)}`, jwt: `eyJ${'a'.repeat(10)}.bbb.ccc.ddd`, boundary: `xsk-${'a'.repeat(16)} \u00e9sk-${'a'.repeat(16)}`,
  pem: `${pem}abc\n-----END RSA PRIVATE KEY-----\nafter`, 'pem-crlf': `${pem.replaceAll('\n', '\r\n')}Proc-Type: 4\r\n\r\nabc\r\n-----END RSA PRIVATE KEY-----\r\nafter`,
  'pem-header-end': `${pem}Comment: x\n-----END RSA PRIVATE KEY-----\nafter`, 'pem-open': `${pem}abc`, 'pem-inline': 'a -----BEGIN X----- b', 'pem-other-end': `${pem}abc\n-----END PUBLIC KEY-----\nafter`,
  'pem-twice': `${pem}a\n-----END RSA PRIVATE KEY-----mid ${pem}b\n-----END RSA PRIVATE KEY-----end`,
  bom: '\ufeffa', 'bom-cut': `\ufeff${'a'.repeat(2050)}`,
  longest: repeat('a', 2048), 'too-long': repeat('a', 2049), 'cut-character': { $repeat: ['\u4e2d', 1000] }, 'cut-surrogates': { $repeat: ['\u{1f600}', 1000] },
};
for (const [name, value] of Object.entries(reasons)) accept(`reason.${name}`, 'fail', ['reason', value]);
accept('reason.decline', 'decline', ['reason', 'token=abc']);
accept('reason.reject-is-raw', 'reject', ['reason', 'token=abc']);

// ---------------------------------------------------------------------------
// One refused value for each limit that no case above reaches
// ---------------------------------------------------------------------------

// The largest `Limit` and `TokenCount` plus one. A `Count` can only be too small.
const limit = 2147483648;
const tokens = 1000000001;
const limits: [base: string, path: string, value: unknown, rule?: string][] = [
  ['offer', 'egressPolicy.activity.maxEventBytes', limit],
  ['offer', 'egressPolicy.reliable.maxPendingEventsPerAgent', limit],
  ['offer', 'egressPolicy.reliable.maxPendingBytesPerAgent', limit],
  ['offer', 'egressPolicy.transfers.workspace.maxBytes', limit],
  ['progress', 'events.1.spill.totalBytes', -1],
  ...['cachedInputTokens', 'cacheWriteInputTokens', 'outputTokens', 'reasoningTokens', 'totalTokens', 'contextTokens']
    .map((field): [string, string, number] => ['progress', `events.9.${field}`, -1]),
  ['complete', 'usage.steps.0.model', 'a'.repeat(161), 'Length'],
  ...['inputTokens', 'cachedInputTokens', 'cacheWriteInputTokens', 'outputTokens', 'reasoningTokens']
    .map((field): [string, string, number] => ['complete', `usage.steps.0.${field}`, tokens]),
  ['complete', 'preparedObservation.initialPromptTokens', tokens],
  ['complete', 'preparedObservation.maxPromptTokens', tokens],
];
for (const [base, path, value, rule = 'Integer'] of limits) refuse(`limit.${path}`, base, rule, path, [path, value]);


// ---------------------------------------------------------------------------
// The maximum of each limit above, and the value below the minimum of each bounded type
// ---------------------------------------------------------------------------

const MAX_SAFE = Number.MAX_SAFE_INTEGER;
for (const [base, path, value, rule] of limits) {
  if (rule === 'Length') accept(`largest.${path}`, base, [path, 'a'.repeat(160)]);
  else if (value === limit) {
    accept(`largest.${path}`, base, [path, limit - 1]);
    refuse(`zero.${path}`, base, 'Integer', path, [path, 0]);
  } else if (value === tokens) {
    accept(`largest.${path}`, base, [path, tokens - 1], ...(path.endsWith('initialPromptTokens') ? [['preparedObservation.maxPromptTokens', tokens - 1] as Edit] : []));
    refuse(`negative.${path}`, base, 'Integer', path, [path, -1]);
  } else accept(`largest.${path}`, base, [path, MAX_SAFE]);
}

// ---------------------------------------------------------------------------
// messages-conn.ts
// ---------------------------------------------------------------------------

/** The smallest and the largest legal integer, and one past each. */
function range(id: string, base: string, path: string, minimum: number, maximum: number): void {
  accept(`${id}.least`, base, [path, minimum]);
  accept(`${id}.most`, base, [path, maximum]);
  refuse(`${id}.below`, base, 'Integer', path, [path, minimum - 1]);
  refuse(`${id}.above`, base, 'Integer', path, [path, maximum === MAX_SAFE ? MAX_SAFE + 1 : maximum + 1]);
  refuse(`${id}.fraction`, base, 'Integer', path, [path, minimum < 0 ? 0.5 : minimum + 0.5]);
}

/** A list of at most `count` items, and one more. */
function items(id: string, base: string, path: string, count: number, make: (index: number) => unknown): void {
  const list = (length: number) => Array.from({ length }, (_, index) => make(index));
  accept(`${id}.most`, base, [path, list(count)]);
  refuse(`${id}.too-many`, base, 'Items', path, [path, list(count + 1)]);
}

/** A text of 1 to `count` code points. */
function filled(id: string, base: string, path: string, count: number, unit = 'a'): void {
  refuse(`${id}.empty`, base, 'Length', path, [path, '']);
  longest(id, base, path, count, 'Length', unit);
}

for (const base of ['hello', 'presence']) {
  items(`${base}.versions`, base, 'protocolVersions', 16, () => 9);
  range(`${base}.version`, base, 'protocolVersions.0', 0, 2147483647);
  filled(`${base}.client`, base, 'clientVersion', 128);
  items(`${base}.harnesses`, base, 'harnesses', 64, (index) => ({ ...harness, id: `h${index}` }));
  refuse(`${base}.harness-twice`, base, 'Duplicate', 'harnesses.1', ['harnesses', [harness, harness]]);
  items(`${base}.unavailable`, base, 'runtimeUnavailable', 64, (index) => ({ ...unavailable, id: `h${index}` }));
  refuse(`${base}.unavailable-twice`, base, 'Duplicate', 'runtimeUnavailable.1', ['runtimeUnavailable', [unavailable, { ...unavailable, retryable: false }]]);
  items(`${base}.toolsets`, base, 'configuredToolsets', 64, (index) => `t${index}`);
  refuse(`${base}.toolsets-twice`, base, 'Duplicate', 'configuredToolsets.1', ['configuredToolsets', ['a', 'a']]);
}
items('hello.capabilities', 'hello', 'capabilities', 64, () => 'x');
range('hello.cursor', 'hello', 'cursor', -MAX_SAFE, MAX_SAFE);
filled('harness.id', 'hello', 'harnesses.0.id', 128);
refuse('harness.id-digit', 'hello', 'Format', 'harnesses.0.id', ['harnesses.0.id', '1a']);
filled('harness.version', 'hello', 'harnesses.0.version', 128);
filled('harness.minimum', 'hello', 'harnesses.0.versionPolicy.minimumVersion', 256);
refuse('harness.policy-state', 'hello', 'Vocabulary', 'harnesses.0.versionPolicy.state', ['harnesses.0.versionPolicy.state', 'warn']);
const caps = 'harnesses.0.capabilities';
refuse('caps.mode', 'hello', 'Vocabulary', `${caps}.selectionModes.0`, [`${caps}.selectionModes.0`, 'auto']);
refuse('caps.mode-twice', 'hello', 'Duplicate', `${caps}.selectionModes.1`, [`${caps}.selectionModes`, ['byok', 'byok']]);
accept('caps.all-modes', 'hello', [`${caps}.selectionModes`, ['device-default', 'adapter-model', 'subscription', 'byok', 'byok-profile']]);
refuse('caps.too-many-modes', 'hello', 'Items', `${caps}.selectionModes`, [`${caps}.selectionModes`, fill('byok', 6)]);
refuse('caps.byok-without-provider', 'hello', 'Relation', caps, [`${caps}.byokProviderId`]);
refuse('caps.provider-without-byok', 'hello', 'Relation', caps, [`${caps}.selectionModes`, ['byok-profile']], [`${caps}.defaultModelModes`]);
refuse('caps.default-mode', 'hello', 'Vocabulary', `${caps}.defaultModelModes.0`, [`${caps}.defaultModelModes.0`, 'subscription']);
refuse('caps.default-twice', 'hello', 'Duplicate', `${caps}.defaultModelModes.1`, [`${caps}.defaultModelModes`, ['byok', 'byok']]);
refuse('caps.default-unsupported', 'hello', 'Relation', `${caps}.defaultModelModes`, [`${caps}.defaultModelModes`, ['adapter-model']]);
refuse('caps.too-many-defaults', 'hello', 'Items', `${caps}.defaultModelModes`, [`${caps}.defaultModelModes`, fill('byok', 4)]);
accept('caps.no-defaults', 'hello', [`${caps}.defaultModelModes`, []]);
filled('caps.provider', 'hello', `${caps}.byokProviderId`, 128);
accept('unavailable.open-cause', 'hello', ['runtimeUnavailable.0.cause', 'gpu_missing']);
refuse('unavailable.cause', 'hello', 'Format', 'runtimeUnavailable.0.cause', ['runtimeUnavailable.0.cause', 'GPU']);

// ---------------------------------------------------------------------------
// messages-agent.ts and agent-egress.ts
// ---------------------------------------------------------------------------

filled('reliable.session', 'egress', 'sessionRef', 512);
filled('reliable.revision', 'egress', 'policyRevision', 160);
refuse('reliable.revision-control', 'egress', 'Format', 'policyRevision', ['policyRevision', 'a\n']);
refuse('reliable.event', 'egress', 'Format', 'eventId', ['eventId', 'e']);
range('reliable.cursor', 'egress', 'cursor', 1, MAX_SAFE);
range('reliable.bytes', 'egress', 'byteCount', 0, 262144);
refuse('reliable.hash', 'egress', 'Format', 'contentHash', ['contentHash', `sha256:${'A'.repeat(64)}`]);
for (const [name, value] of Object.entries({ null: null, number: -0.5, text: '', list: [] })) accept(`reliable.payload-${name}`, 'egress', ['payload', value]);
accept('reliable.payload-largest', 'egress', ['payload', repeat('a', 262142)]);
refuse('reliable.payload-too-large', 'egress', 'Bytes', 'payload', ['payload', repeat('a', 262143)]);
accept('reliable.payload-deepest', 'egress', ['payload', nest(null, 129, 1)]);
stricter('reliable.payload-too-deep', 'egress', 'Json', ['payload', nest(null, 130, 1)]);
filled('ack.session', 'ack', 'sessionRef', 512);
range('ack.cursor', 'ack', 'cursor', 1, MAX_SAFE);
refuse('ack.receipt', 'ack', 'Format', 'receiptId', ['receiptId', 'r']);

refuse('read.surface', 'read', 'Vocabulary', 'surface', ['surface', 'home']);
refuse('read.actor-kind', 'read', 'Vocabulary', 'actor.kind', ['actor.kind', 'host']);
filled('read.actor', 'read', 'actor.id', 512);
refuse('read.actor-control', 'read', 'Format', 'actor.id', ['actor.id', 'a\u007f']);
refuse('read.runtime', 'read', 'Vocabulary', 'runtime', ['runtime', 'grok']);
filled('read.target', 'read', 'target', 1024);
refuseEach('read.target', 'read', 'Format', 'target', {
  absolute: '/a', backslash: 'a\\b', dot: './a', dots: 'a/..', 'empty-segment': 'a//b', trailing: 'a/', control: 'a\u0000',
});
accept('read.target-dotted', 'read', ['target', '.a/..b/c..']);
accept('read.cwd-drive', 'read', ['cwd', 'c:\\x']);
accept('read.cwd-slash-drive', 'read', ['cwd', 'C:/x']);
refuseEach('read.cwd', 'read', 'Format', 'cwd', { relative: 'a/b', drive: 'c:x', digit: '1:/x', control: '/a\n', 'wide-drive': '\uff23:/x' });
accept('read.cwd-longest', 'read', ['cwd', repeat('/', 4096)]);
refuse('read.cwd-too-long', 'read', 'Length', 'cwd', ['cwd', repeat('/', 4097)]);
refuse('read.cwd-empty', 'read', 'Length', 'cwd', ['cwd', '']);
refuse('read.decode', 'read', 'Vocabulary', 'decodeAs', ['decodeAs', 'base64']);
refuse('read.mime-short', 'read', 'Length', 'mimeType', ['mimeType', 'a/']);
accept('read.mime-shortest', 'read', ['mimeType', 'a/b']);
accept('read.mime-longest', 'read', ['mimeType', `a/${'b'.repeat(253)}`]);
refuse('read.mime-too-long', 'read', 'Length', 'mimeType', ['mimeType', `a/${'b'.repeat(254)}`]);
refuseEach('read.mime', 'read', 'Format', 'mimeType', { slashes: 'a/b/c', space: 'a/b c', parameter: 'a/b;c', bare: 'abc' });
range('read.max-bytes', 'read', 'policy.maxBytes', 1, 2147483647);
refuse('read.no-mimes', 'read', 'Items', 'policy.allowedMimeTypes', ['policy.allowedMimeTypes', []]);
items('read.mimes', 'read', 'policy.allowedMimeTypes', 32, () => 'a/b');

refuse('receipt.decision', 'receipt.denied', 'Vocabulary', 'decision', ['decision', 'held']);
range('receipt.cursor', 'receipt.denied', 'cursor', 1, MAX_SAFE);
refuse('receipt.denied-bytes', 'receipt.denied', 'Integer', 'byteCount', ['byteCount', 1]);
accept('receipt.denied-negative-zero', 'receipt.denied', ['byteCount', -0]);
accept('receipt.open-reason', 'receipt.denied', ['reason', 'gpu-lost']);
refuse('receipt.reason', 'receipt.denied', 'Format', 'reason', ['reason', 'GPU']);
refuse('receipt.denied-blob', 'receipt.denied', 'UnknownField', 'blobRef', ['blobRef', blob]);
refuse('receipt.allowed-reason', 'receipt.allowed', 'UnknownField', 'reason', ['reason', 'symlink']);
accept('receipt.no-bytes', 'receipt.allowed', ['byteCount', 0], ['blobRef.size', 0]);
accept('receipt.most-bytes', 'receipt.allowed', ['byteCount', MAX_SAFE], ['blobRef.size', MAX_SAFE]);
refuse('receipt.negative-bytes', 'receipt.allowed', 'Integer', 'byteCount', ['byteCount', -1], ['blobRef.size', -1]);
refuse('receipt.blob-size', 'receipt.allowed', 'Relation', 'blobRef.size', ['blobRef.size', 2]);
refuse('receipt.blob-hash', 'receipt.allowed', 'Relation', 'blobRef.contentHash', ['blobRef.contentHash', `sha256:${'c'.repeat(64)}`]);
refuse('receipt.blob-type', 'receipt.allowed', 'Relation', 'blobRef.contentType', ['blobRef.contentType', 'text/html']);
accept('receipt.blob-extra', 'receipt.allowed', ['blobRef.zz', 1]);

range('projection.host-revision', 'projection', 'hostRevision', 0, MAX_SAFE);
refuseEach('projection.revision', 'projection', 'Format', 'agentRef.profileRevision', {
  zero: '0', 'leading-zero': '07', 'too-large': '9223372036854775808', text: 'r7',
});
accept('projection.revision-largest', 'projection', ['agentRef.profileRevision', '9223372036854775807']);
refuse('projection.agent', 'projection', 'Format', 'agentRef.agentId', ['agentRef.agentId', '..']);
accept('projection.largest', 'projection', ['projection', repeat('a', 65534)]);
refuse('projection.too-large', 'projection', 'Bytes', 'projection', ['projection', repeat('a', 65535)]);
accept('projection.deepest', 'projection', ['projection', nest('a', 129, 1)]);
stricter('projection.too-deep', 'projection', 'Json', ['projection', nest('a', 130, 1)]);

range('draft.revision', 'draft', 'revision', 1, MAX_SAFE);
range('draft.offset', 'draft', 'offset', 0, MAX_SAFE);
accept('draft.empty', 'draft', ['text', '']);
accept('draft.largest', 'draft', ['text', repeat('a', 16384)]);
refuse('draft.too-large', 'draft', 'Bytes', 'text', ['text', repeat('a', 16385)]);
// 5462 characters of 3 bytes are 16386 bytes.
refuse('draft.bytes', 'draft', 'Bytes', 'text', ['text', repeat('\u4e2d', 5462)]);
refuse('draft.overflow', 'draft', 'Vocabulary', 'overflow', ['overflow', false]);

filled('publish.contract', 'publish', 'contract', 160);
refuseEach('publish.contract', 'publish', 'Format', 'contract', { start: '.a', space: 'a b' });
range('publish.cursor', 'publish', 'cursor', 1, MAX_SAFE);
refuse('publish.message-id', 'publish', 'Format', 'messageId', ['messageId', 'm']);
refuse('publish.content-type', 'publish', 'Vocabulary', 'contentType', ['contentType', 'text/html']);
refuse('publish.body-empty', 'publish', 'Format', 'body', ['body', ''], ['byteCount', 1]);
accept('publish.body-largest', 'publish', ['body', repeat('a', 262144)], ['byteCount', 262144]);
refuse('publish.body-too-large', 'publish', 'Bytes', 'body', ['body', repeat('a', 262145)], ['byteCount', 262144]);
refuse('publish.no-bytes', 'publish', 'Integer', 'byteCount', ['byteCount', 0]);
refuse('publish.too-many-bytes', 'publish', 'Integer', 'byteCount', ['byteCount', 262145]);
refuse('publish.byte-count', 'publish', 'Relation', 'byteCount', ['byteCount', 4]);
accept('publish.byte-count-utf8', 'publish', ['body', '\u4e2d'], ['byteCount', 3]);
refuse('publish.plain-sealing', 'publish', 'UnknownField', 'sealing', ['sealing', {}]);
refuse('publish.both', 'publish', 'UnknownField', 'body', ['sealed', sealed('agent-message')]);
refuse('publish.sealed-body', 'publish.sealed', 'UnknownField', 'body', ['body', 'x']);
refuse('publish.sealed-hash', 'publish.sealed', 'UnknownField', 'contentHash', ['contentHash', hash]);
refuse('publish.sealed-category', 'publish.sealed', 'Vocabulary', 'sealed.category', ['sealed.category', 'task-output']);
const { ciphertext: __, ...blobMessage } = { ...sealedBlob, category: 'agent-message' } as any;
accept('publish.sealed-blob', 'publish.sealed', ['sealed', blobMessage]);

refuse('disposition.outcome', 'disposition', 'Vocabulary', 'outcome', ['outcome', 'queued']);
refuse('disposition.receipt', 'disposition', 'Format', 'receiptId', ['receiptId', 'r']);
filled('disposition.reason', 'disposition', 'reasonCode', 160);
refuseEach('disposition.reason', 'disposition', 'Format', 'reasonCode', { start: '-a', slash: 'a/b' });
refuse('disposition.both', 'disposition', 'Relation', '', ['contentMac', sealed('agent-message').contentMac]);
refuse('disposition.neither', 'disposition', 'Relation', '', ['contentHash']);
refuse('disposition.mac', 'disposition.sealed', 'Format', 'contentMac', ['contentMac', hash]);

// ---------------------------------------------------------------------------
// input-preparation.ts
// ---------------------------------------------------------------------------

for (const path of ['profileId', 'policyRevision', 'source.revision', 'source.digest', 'selection.model.id', 'selection.model.name',
  'selection.model.provider', 'accountingPolicyRef.revision', 'accountingPolicyRef.ruledRuntime',
  'accountingPolicyRef.ruledTarget.modelId', 'accountingPolicyRef.ruledResidualKeys.0']) {
  filled(`preparation.${path}`, 'preparation', path, 512);
  refuse(`preparation.${path}.control`, 'preparation', 'Format', path, [path, 'a\n']);
}
for (const path of ['selection.model.baseUrl', 'accountingPolicyRef.ruledTarget.endpoint']) {
  filled(`preparation.${path}`, 'preparation', path, 2048);
  refuse(`preparation.${path}.control`, 'preparation', 'Format', path, [path, 'a\u007f']);
}
for (const path of ['low', 'off', 'minimal', 'medium', 'high', 'xhigh', 'max'].map((level) => `selection.model.thinkingLevelMap.${level}`)) {
  filled(`preparation.${path}`, 'preparation', path, 64);
  accept(`preparation.${path}.null`, 'preparation', [path, null]);
  refuse(`preparation.${path}.missing`, 'preparation', 'Missing', path, [path]);
  refuse(`preparation.${path}.format`, 'preparation', 'Format', path, [path, 'a.b']);
}
for (const path of ['selection.model.contextWindow', 'selection.model.maxTokens', 'selection.options.maxTokens']) {
  range(`preparation.${path}`, 'preparation', path, 1, MAX_SAFE);
}
for (const path of ['agentMemory', 'selection.model.api', 'selection.model.input.0', 'selection.model.compat.maxTokensField',
  'selection.model.compat.thinkingFormat', 'selection.options.cacheRetention', 'selection.options.toolChoice', 'selection.options.reasoningEffort']) {
  refuse(`preparation.${path}`, 'preparation', 'Vocabulary', path, [path, 'read-write-if-admitted']);
}
refuse('preparation.no-input', 'preparation', 'Items', 'selection.model.input', ['selection.model.input', []]);
items('preparation.input', 'preparation', 'selection.model.input', 8, () => 'text');
refuse('preparation.deadline', 'preparation', 'Format', 'deadlineAt', ['deadlineAt', '2026-01-01T00:00']);
accept('preparation.inline-largest', 'preparation', ['context.inline', repeat('a', 65536)]);
accept('preparation.inline-empty', 'preparation', ['context.inline', '']);
refuse('preparation.inline-too-large', 'preparation', 'Bytes', 'context.inline', ['context.inline', repeat('a', 65537)]);
refuse('preparation.inline-bytes', 'preparation', 'Bytes', 'context.inline', ['context.inline', repeat('\u4e2d', 21846)]);
refuse('preparation.context-both', 'preparation', 'UnknownField', 'context.blobRef', ['context.blobRef', blob]);
refuse('preparation.context-empty', 'preparation', 'Missing', 'context.blobRef', ['context', {}]);
refuse('preparation.blob-hash', 'preparation.blob', 'Relation', 'context.blobRef.contentHash', ['context.contentHash', `sha256:${'c'.repeat(64)}`]);
items('preparation.toolsets', 'preparation', 'requiredToolsets', 17, (index) => `t${index}`);
refuse('preparation.toolsets-twice', 'preparation', 'Duplicate', 'requiredToolsets.1', ['requiredToolsets', ['a', 'a']]);
filled('preparation.toolset', 'preparation', 'requiredToolsets.0', 128);
items('preparation.residual-keys', 'preparation', 'accountingPolicyRef.ruledResidualKeys', 64, () => 'k');

refuse('provisioning.request', 'provisioning', 'Format', 'requestId', ['requestId', 'r']);
refuse('memory-intent.intent', 'memory-intent', 'Format', 'intentId', ['intentId', 'i']);
refuse('memory-intent.revision', 'memory-intent', 'Format', 'agentRef.profileRevision', ['agentRef.profileRevision', 'r7']);
filled('key-package.scope', 'key-package', 'scopeId', 512, '\u{1f600}');
range('key-package.epoch', 'key-package', 'epoch', 1, MAX_SAFE);

// ---------------------------------------------------------------------------
// http-api.ts
// ---------------------------------------------------------------------------

/** Text that a pairing stores: its length counts UTF-16 code units. */
function pairing(id: string, base: string, path: string, units: number): void {
  accept(`${id}.longest`, base, [path, repeat('a', units)]);
  accept(`${id}.longest-pairs`, base, [path, repeat('\u{1f600}', units / 2)]);
  refuse(`${id}.too-long`, base, 'Format', path, [path, repeat('a', units + 1)]);
  refuse(`${id}.too-many-units`, base, 'Format', path, [path, repeat('\u{1f600}', units / 2 + 1)]);
  refuseEach(id, base, 'Format', path, { empty: '', c0: 'a\u0001', del: 'a\u007f', c1: 'a\u0085' });
}

pairing('pair.device-name', 'pair-request', 'deviceName', 64);
pairing('pair.device-id', 'pair-response', 'deviceId', 64);
pairing('pair.tenant', 'pair-response', 'tenantId', 200);
refuseEach('pair.tenant-space', 'pair-response', 'Format', 'tenantId', {
  start: ' a', end: 'a ', bom: '\ufeffa', separator: 'a\u2028', ideographic: '\u3000a',
});
accept('pair.tenant-inner-space', 'pair-response', ['tenantId', 'a b']);
accept('pair.name-space', 'pair-request', ['deviceName', ' a ']);
range('pair.expires', 'pair-response', 'expiresIn', 1, MAX_SAFE);
range('token.expires', 'token-response', 'expiresIn', 1, MAX_SAFE);
refuseEach('pair.machine', 'pair-request', 'Format', 'machineId', { short: 'a'.repeat(63), long: 'a'.repeat(65), upper: 'A'.repeat(64) });
accept('pair.digest-null', 'pair-request', ['expectedDeviceDigest', null]);
refuse('pair.digest-missing', 'pair-request', 'Missing', 'expectedDeviceDigest', ['expectedDeviceDigest']);
for (const [base, path] of [['pair-request', 'expectedDeviceDigest'], ['superseded', 'currentDeviceDigest']] as const) {
  refuseEach(`digest.${base}`, base, 'Format', path, { short: 'A'.repeat(42), long: 'A'.repeat(44), tail: `${'A'.repeat(42)}B`, padded: `${'A'.repeat(43)}=` });
}
for (const [base, path] of [['superseded', 'error'], ['superseded', 'code'], ['code-invalid', 'error'], ['code-invalid', 'code']] as const) {
  refuse(`literal.${base}.${path}`, base, 'Vocabulary', path, [path, 'x']);
}
refuse('presence.level', 'presence', 'Vocabulary', 'level', ['level', 'busy']);
accept('presence.detail-empty', 'presence', ['detail', '']);
longest('presence.detail', 'presence', 'detail', 512, 'Length', '\u{1f600}');
range('poll.after', 'poll-query', 'afterSeq', 0, MAX_SAFE);
range('poll.cursor', 'poll-query', 'cursor', 0, MAX_SAFE);
range('page.cursor', 'poll-response', 'cursor', -MAX_SAFE, MAX_SAFE);
range('page.events', 'poll-response', 'ingress.activityMaxEvents', 1, MAX_SAFE);
range('page.bytes', 'poll-response', 'ingress.activityMaxBytes', 2, MAX_SAFE);
accept('page.many-events', 'poll-response', ['events', fill(1, 300)]);
items('send.messages', 'send-request', 'messages', 256, () => ({ v: 1, id: uuid }));
range('send.version', 'send-request', 'messages.0.v', 1, MAX_SAFE);
refuse('send.id', 'send-request', 'Format', 'messages.0.id', ['messages.0.id', 'i']);
refuseEach('send.entry', 'send-request', 'Type', 'messages.0', { array: [], text: 'x', null: null });
range('response.accepted', 'send-response', 'accepted', 0, MAX_SAFE);
range('response.rejected', 'send-response', 'rejected', 0, MAX_SAFE);
items('response.outcomes', 'send-response', 'outcomes', 256, () => ({ id: uuid, outcome: 'accepted' }));
refuse('response.id', 'send-response', 'Format', 'outcomes.0.id', ['outcomes.0.id', 'i']);
refuse('response.outcome', 'send-response', 'Vocabulary', 'outcomes.0.outcome', ['outcomes.0.outcome', 'lost']);
accept('response.unknown-reason', 'send-response', ['outcomes.0.reason', 'Disk Full']);
accept('response.reason-empty', 'send-response', ['outcomes.0.reason', '']);
accept('response.reason-unknown', 'send-response', ['outcomes.0.reason', 'unknown']);
longest('response.reason', 'send-response', 'outcomes.0.reason', 64, 'Length', '\u{1f600}');
for (const name of ['payload_invalid', 'limit_exceeded', 'state_conflict', 'unsupported', 'protocol_version_unsupported', 'type_unsupported']) {
  accept(`response.reason-${name}`, 'send-response', ['outcomes.0.reason', name]);
}

range('create-blob.size', 'blob-request', 'size', 0, MAX_SAFE);
accept('create-blob.type-is-free', 'blob-request', ['contentType', '']);
refuseEach('create-blob.hash', 'blob-request', 'Format', 'contentHash', {
  bare: 'a'.repeat(64), short: `sha256:${'a'.repeat(63)}`, long: `sha256:${'a'.repeat(65)}`, upper: `sha256:${'A'.repeat(64)}`, algorithm: `sha512:${'a'.repeat(64)}`,
});

// InputPreparationCompletionRequest & InputPreparationReadback
refuse('prep-completion.outcome', 'preparation-completion.rejected', 'Vocabulary', 'outcome', ['outcome', 'pending']);
refuse('prep-completion.prepared-reason', 'preparation-completion.program', 'UnknownField', 'reason', ['reason', 'scope_denied']);
refuse('prep-completion.rejected-receipt', 'preparation-completion.rejected', 'UnknownField', 'receipt', ['receipt', preparationReceiptProgram]);
refuse('prep-completion.reason-unknown', 'preparation-completion.rejected', 'Vocabulary', 'reason', ['reason', 'unknown_reason']);
refuse('prep-completion.state', 'preparation-completion', 'Vocabulary', 'receipt.state', ['receipt.state', 'pending']);
refuse('prep-completion.ready-true-with-reasons', 'preparation-completion', 'Relation', 'receipt.ready', ['receipt.ready', true]);
refuse('prep-completion.ready-false-without-reasons', 'preparation-completion.program', 'Relation', 'receipt.ready', ['receipt.ready', false]);
items('prep-completion.reasons', 'preparation-completion', 'receipt.readinessReasons', 16, () => 'failed');
refuse('prep-completion.reason-value', 'preparation-completion', 'Vocabulary', 'receipt.readinessReasons.0', ['receipt.readinessReasons', ['unknown']]);
refuse('prep-completion.expires', 'preparation-completion', 'Format', 'receipt.artifactExpiresAt', ['receipt.artifactExpiresAt', '2026-01-01T00:00']);
refuseEach('prep-completion.tarball', 'preparation-completion', 'Format', 'receipt.binding.runtime.tarballIntegrity', {
  prefix: 'sha256-abc', empty: 'sha512-', padOnly: 'sha512-==', threePads: 'sha512-a===', urlChar: 'sha512-a_b',
});
accept('prep-completion.tarball-one-pad', 'preparation-completion', ['receipt.binding.runtime.tarballIntegrity', 'sha512-abc=']);
accept('prep-completion.tarball-no-pad', 'preparation-completion', ['receipt.binding.runtime.tarballIntegrity', 'sha512-abc']);
for (const field of ['provenanceDigest', 'closureDigest']) {
  refuseEach(`prep-completion.${field}`, 'preparation-completion', 'Format', `receipt.binding.runtime.${field}`, {
    short: 'a'.repeat(63), long: 'a'.repeat(65), upper: 'A'.repeat(64), prefixed: hash,
  });
}
range('prep-completion.compiler-version', 'preparation-completion', 'receipt.binding.runtime.compilerVersion', 0, MAX_SAFE);
refuse('prep-completion.runtime-mix-package', 'preparation-completion', 'UnknownField', 'receipt.binding.runtime.name', ['receipt.binding.runtime.name', 'pi-runtime']);
refuse('prep-completion.runtime-mix-program', 'preparation-completion.program', 'UnknownField', 'receipt.binding.runtime.packageName', ['receipt.binding.runtime.packageName', '@acme/pi']);
refuseEach('prep-completion.program-commit', 'preparation-completion.program', 'Format', 'receipt.binding.runtime.commit', {
  short: 'a'.repeat(39), long: 'a'.repeat(41), upper: 'A'.repeat(40), nonHex: `${'a'.repeat(39)}g`, newline: `${'a'.repeat(40)}\n`,
});
filled('prep-completion.program-name', 'preparation-completion.program', 'receipt.binding.runtime.name', 512);
filled('prep-completion.program-version', 'preparation-completion.program', 'receipt.binding.runtime.version', 512);
range('prep-completion.request-bytes', 'preparation-completion', 'receipt.artifact.requestBytes', 0, MAX_SAFE);
range('prep-completion.projection-bytes', 'preparation-completion', 'receipt.artifact.projectionBytes', 0, MAX_SAFE);
refuse('prep-completion.projection-version', 'preparation-completion', 'Integer', 'receipt.artifact.projection.version', ['receipt.artifact.projection.version', 2]);
refuse('prep-completion.projection-kind', 'preparation-completion', 'Vocabulary', 'receipt.artifact.projection.kind', ['receipt.artifact.projection.kind', 'partial']);
refuse('prep-completion.projection-digest', 'preparation-completion', 'Format', 'receipt.artifact.projection.digest', ['receipt.artifact.projection.digest', hash]);
items('prep-completion.residual', 'preparation-completion', 'receipt.artifact.residual', 64, (index) => ({ key: `k${index}`, valueClass: 'constant' }));
refuse('prep-completion.residual-class', 'preparation-completion', 'Vocabulary', 'receipt.artifact.residual.0.valueClass', ['receipt.artifact.residual.0.valueClass', 'string']);
accept('prep-completion.tool-names-empty', 'preparation-completion', ['receipt.artifact.toolNames', []]);
refuse('prep-completion.tool-name-empty', 'preparation-completion', 'Length', 'receipt.artifact.toolNames.0', ['receipt.artifact.toolNames', ['']]);
refuse('prep-completion.counter-authority', 'preparation-completion', 'Vocabulary', 'receipt.counter.authority', ['receipt.counter.authority', 'host']);
range('prep-completion.counter-value', 'preparation-completion', 'receipt.counter.value', 0, MAX_SAFE);
accept('prep-completion.coverage-reason-empty', 'preparation-completion', ['receipt.counter.coverage.reason', '']);
longest('prep-completion.coverage-reason', 'preparation-completion', 'receipt.counter.coverage.reason', 512);
refuse('prep-completion.provider-digest', 'preparation-completion', 'Format', 'receipt.counter.providerEvidence.projectionDigest', ['receipt.counter.providerEvidence.projectionDigest', 'a'.repeat(63)]);
range('prep-completion.http-status', 'preparation-completion', 'receipt.counter.providerEvidence.asserted.httpStatus', -MAX_SAFE, MAX_SAFE);
accept('prep-completion.usage-fields-empty', 'preparation-completion', ['receipt.counter.providerEvidence.asserted.usageFields', {}]);
accept('prep-completion.usage-fields-order', 'preparation-completion', ['receipt.counter.providerEvidence.asserted.usageFields', { b: 1, 2: 2, a: 3, 1: 4 }]);
refuse('prep-completion.usage-fields-empty-key', 'preparation-completion', 'Length', 'receipt.counter.providerEvidence.asserted.usageFields', ['receipt.counter.providerEvidence.asserted.usageFields', { '': 1 }]);
refuse('prep-completion.usage-fields-control-key', 'preparation-completion', 'Format', 'receipt.counter.providerEvidence.asserted.usageFields.a\nb', ['receipt.counter.providerEvidence.asserted.usageFields', { 'a\nb': 1 }]);
refuse('prep-completion.called-at', 'preparation-completion', 'Format', 'receipt.counter.calledAt', ['receipt.counter.calledAt', '2026-01-01']);
refuse('prep-completion.completed-at', 'preparation-completion', 'Format', 'receipt.counter.completedAt', ['receipt.counter.completedAt', '2026-01-01']);

refuse('prep-readback.tenant-empty', 'preparation-readback.pending', 'Format', 'tenantId', ['tenantId', '']);
refuse('prep-readback.device-empty', 'preparation-readback.pending', 'Format', 'deviceId', ['deviceId', '']);
refuse('prep-readback.status', 'preparation-readback.pending', 'Vocabulary', 'status', ['status', 'failed']);
refuse('prep-readback.pending-receipt', 'preparation-readback.pending', 'Relation', 'receipt', ['receipt', preparationReceiptProgram]);
refuse('prep-readback.pending-reason', 'preparation-readback.pending', 'Relation', 'reason', ['reason', 'scope_denied']);
refuse('prep-readback.pending-completed', 'preparation-readback.pending', 'Relation', 'completedAt', ['completedAt', '2026-01-01T00:00:03.000Z']);
refuse('prep-readback.prepared-no-receipt', 'preparation-readback.prepared', 'Relation', 'receipt', ['receipt']);
refuse('prep-readback.prepared-reason', 'preparation-readback.prepared', 'Relation', 'reason', ['reason', 'scope_denied']);
refuse('prep-readback.prepared-no-completed', 'preparation-readback.prepared', 'Relation', 'completedAt', ['completedAt']);
refuse('prep-readback.rejected-receipt', 'preparation-readback.rejected', 'Relation', 'receipt', ['receipt', preparationReceiptProgram]);
refuse('prep-readback.rejected-no-reason', 'preparation-readback.rejected', 'Relation', 'reason', ['reason']);
refuse('prep-readback.rejected-no-completed', 'preparation-readback.rejected', 'Relation', 'completedAt', ['completedAt']);

// ---------------------------------------------------------------------------
// tool_use.input and tool_result.output sit three levels deep
// ---------------------------------------------------------------------------

for (const [name, path] of [['input', 'events.1.input'], ['output', 'events.2.output']] as const) {
  accept(`tool.${name}-deepest`, 'progress', [path, nest(null, 127, 1)]);
  stricter(`tool.${name}-too-deep`, 'progress', 'Json', [path, nest(null, 128, 1)]);
}

// ---------------------------------------------------------------------------
// JSON that JSON.stringify never writes
// ---------------------------------------------------------------------------

text('text.integer-forms', 'task.progress', '{ "seq" : 1.0e1, "events" : [] }');
text('text.negative-zero', 'task.progress', '{"seq":-0,"events":[{"type":"new","n":-0.0}]}');
text('text.repeated-key', 'task.cancel', '{"reason":1,"x":2,"reason":"last"}');
text('text.proto', 'task.progress', '{"seq":1,"events":[{"type":"new","__proto__":1,"a":{"__proto__":2}}],"__proto__":3}');
text('text.numbers', 'task.progress', `{"seq":1,"events":[{"type":"new","n":[1E21,1e20,123456789012345680000,1e-6,1e-7,1.5e300,-2.50,5e-324,0.1,9007199254740993,18446744073709551616,1.7976931348623157e308,100,0.00001234,12345.678e-3]}]}`);
text('text.array-indexes', 'task.progress', '{"seq":1,"events":[{"type":"new","o":{"b":1,"4294967295":2,"4294967294":3,"01":4,"10":5,"9":6,"-1":7}}]}');
text('text.escapes', 'task.cancel', String.raw`{"reason":"\u0041\/\u001f\u007f\u2028\ud83d\ude00\b\f\n\r\t\"\\"}`);
const egressWith = (value: string) => JSON.stringify(bases.egress![1]).replace('{"b":1,"a":[null]}', value);
text('text.egress-proto', 'agent.egress.reliable', egressWith('{"__proto__":{"a":1},"b":{"__proto__":2,"c":[{"__proto__":3}]},"constructor":4}'));
text('text.egress-order', 'agent.egress.reliable', egressWith('{"b":1,"2":2,"a":3,"1":4,"a":5}'));
text('text.egress-infinite', 'agent.egress.reliable', egressWith('1e400'), 'Json');
for (const [name, type] of [['hello', 'conn.hello'], ['ack', 'agent.egress.ack'], ['pair', 'PairRequest'], ['page', 'EventsPollResponse'], ['send', 'MessagesSendRequest']] as const) {
  text(`text.${name}-array`, type, '[]', 'Type');
}
text('text.payload-array', 'task.started', '[]', 'Type');
text('text.payload-null', 'task.started', 'null', 'Type');
text('text.strict-proto', 'task.steer_refused', `{"steerMessageId":"${uuid}","reason":"task_not_active","__proto__":1}`, 'UnknownField');
text('text.infinite', 'task.steer_refused', '1e400', 'Json');
stricterText('text.infinite-unknown', 'task.cancel', '{"reason":"x","new":1e400}', 'Json');
stricterText('text.infinite-input', 'task.progress', '{"seq":1,"events":[{"type":"tool_use","tool":"t","input":1e400}]}', 'Json');
text('text.schema-surrogate', 'task.offer', JSON.stringify(apply(bases.offer![1], [[at, { type: 'object', description: '\ud800' }]])), 'Json');

const seen = new Set<string>();
for (const row of rows as { id?: string }[]) {
  if (row.id !== undefined && seen.has(row.id)) throw new Error(`the id ${row.id} repeats`);
  if (row.id !== undefined) seen.add(row.id);
}
writeFileSync(here('v9.cases.ndjson'), `${rows.map((row) => JSON.stringify(row)).join('\n')}\n`);
const swept = rows.reduce((sum, row: any) => sum + (row.sweep?.length ?? 0), 0);
console.log(`${Object.keys(bases).length} bases with ${swept} swept edits, ${seen.size} cases, ${rows.filter((row: any) => row.refused).length} refused`);
