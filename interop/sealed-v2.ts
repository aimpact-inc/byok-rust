// This suite runs from an isolated consumer of the staged v10 SDK. See run.sh.
import { canonicalizeJson } from '@byok-sdk/wire/internal';
import { sha256 } from '@byok-sdk/wire/crypto';
import { MemberChain, type SealedContentHeaderV2 } from '@byok-sdk/wire/sealed-payload';
// Only the test boundary can inject the disposable bytes shared with Rust.
import { scopeKeyFromBytes } from './sealed-source/scope-key.ts';
import { Opener, Sealer } from './sealed-source/sealed-content.ts';
import { randomBytes } from 'node:crypto';
import { VERSION, createEnvelope, decodeEnvelope, encodeEnvelope } from '@byok-sdk/wire';
import {
  type Case, type Rust, RUST, TS, awkwardText, b64, check, equal, flip, flipByte,
  id, runCases, scopedMembers, unb64, uuid,
} from './interop';

equal(VERSION, 10, 'the TypeScript peer must use wire v10');
const maxBytes = 1024 * 1024;

function fixture(blob: boolean) {
  const tenantId = `tenant-${id()}`;
  const identity = { taskId: `task-${id()}`, steerId: uuid() };
  const binding = {
    tenantId, family: 'task.steer', direction: 'server-to-daemon' as const, identity,
    deviceId: 'device-1', agentRef: { agentId: 'agent-1', profileRevision: '3' },
    categories: ['task-input'] as const, notAfter: null,
  };
  const plaintext = { text: awkwardText(), nested: [null, true, 9007199254740991], fill: 'x'.repeat(blob ? 400_000 : 500) };
  const scopeKey = randomBytes(32);
  const args = { ...identity, tenantId, scopeId: `scope-${id()}`, epoch: 2, maxBytes };
  return { args, binding, plaintext, scopeKey };
}

// Substitute another real member of the same scope for the sender. Every field remains well formed.
function changes(header: SealedContentHeaderV2, bytes: Uint8Array, other: string) {
  return [
    ['signature', { ...header, sig: flip(header.sig) }, bytes],
    ['sender', { ...header, sender: other }, bytes],
    ['salt', { ...header, salt: flip(header.salt) }, bytes],
    ['nonce', { ...header, nonce: flip(header.nonce) }, bytes],
    ['ciphertext', header, flipByte(bytes, 3)],
  ] as const;
}

async function rustWrites(rust: Rust, blob: boolean) {
  const { args, binding, plaintext, scopeKey } = fixture(blob);
  const made = await rust.ok('seal', {
    ...args, messageId: uuid(), content: canonicalizeJson(plaintext), scopeKey: b64(scopeKey),
  });
  const applied = await MemberChain.empty(args.tenantId).apply( made.entries.map((entry: string) => JSON.parse(entry)),
  );
  check(applied.ok, 'TS refused the Rust member chain');
  const chain = applied.chain;
  const policy = chain.scope(args.scopeId);
  check(policy && policy.categories.includes('task-input'), 'scope does not allow task input');
  const envelope = decodeEnvelope(made.sealed.envelope);
  check(envelope.type === 'task.steer' && envelope.payload.sealed !== undefined, 'expected a sealed steer');
  equal(envelope.task_id, args.taskId, 'task');
  equal(envelope.payload.steerId, args.steerId, 'steer');
  const { ciphertext, ciphertextRef, ...header } = envelope.payload.sealed;
  equal(header.chainHead, chain.head, 'verified chain head');
  equal(header.sender, made.sender, 'signing member');
  equal(ciphertextRef !== undefined, blob, 'ciphertext location');
  const bytes = unb64(ciphertext ?? made.sealed.blob);
  if (ciphertextRef) {
    equal(ciphertextRef.size, bytes.length, 'blob size');
    equal(ciphertextRef.contentHash, await hashOf(bytes), 'blob hash');
  }
  let keyReads = 0;
  const open = async (received: SealedContentHeaderV2, data: Uint8Array) => {
    const sender = chain.member(received.sender);
    check(sender && policy.members.includes(received.sender), 'sender missing from verified scope');
    const opener = new Opener({ scopeId: args.scopeId, minEpoch: args.epoch, binding });
    const verified = await opener.verify(
      ciphertextRef ? { ...received, ciphertextRef } : { ...received, ciphertext: b64(data) },
      sender, ciphertextRef ? data : undefined,
    );
    if (!verified.ok) return verified;
    keyReads++;
    return verified.verified.open(scopeKeyFromBytes(scopeKey), maxBytes);
  };
  const other = policy.members.find(member => member !== header.sender)!;
  for (const [name, altered, data] of changes(header, bytes, other)) {
    equal(await open(altered, data), { ok: false, reason: 'sealed_open_failed' }, name);
    equal(keyReads, 0, `key lookup after changing ${name}`);
  }
  const opened = await open(header, bytes);
  check(opened.ok, 'TS refused the original content');
  equal(opened.header.sender, made.sender, 'verified sender');
  equal(opened.plaintext, plaintext, 'plaintext');
  equal(keyReads, 1, 'scope key reads');
}

async function hashOf(data: Uint8Array) {
  return `sha256:${Buffer.from(await sha256(data)).toString('hex')}`;
}

async function tsWrites(rust: Rust, blob: boolean) {
  const { args, binding, plaintext, scopeKey } = fixture(blob);
  const { client, device, entries, head } = await scopedMembers(args.tenantId, args.scopeId);
  const sealed = await new Sealer({
    scopeKey: scopeKeyFromBytes(scopeKey), scopeId: args.scopeId, epoch: args.epoch, chainHead: head,
    sender: { signingPublicJwk: client.keys.signing.publicJwk, signingPrivateKey: client.keys.signing.privateKey },
    category: 'task-input', binding,
  }).seal(plaintext, maxBytes);
  equal(sealed.kind, blob ? 'blob' : 'inline', 'ciphertext location');
  const fields = sealed.kind === 'blob' ? sealed.upload.finish({ blobId: 'blob-1', contentType: 'application/octet-stream' }) : sealed.fields;
  const { ciphertext: inline, ciphertextRef: _ref, ...header } = fields;
  const ciphertext = sealed.kind === 'blob' ? sealed.upload.ciphertext : unb64(inline);
  const input = async (received: SealedContentHeaderV2, data: Uint8Array) => {
    const location = blob
      ? { ciphertextRef: { blobId: 'blob-1', contentHash: await hashOf(data), size: data.length, contentType: 'application/octet-stream' } }
      : { ciphertext: b64(data) };
    check(received.category === 'task-input', 'wrong category for task.steer');
    const payload = { steerId: args.steerId, sealed: { ...received, category: received.category, ...location } };
    const envelope = encodeEnvelope(createEnvelope('task.steer', payload, { taskId: args.taskId, seq: 1 }));
    return { ...args, entries, envelope, ...(blob ? { blob: b64(data) } : {}) };
  };
  for (const [name, altered, data] of changes(header, ciphertext, device.bundle.memberId)) {
    // No scope key: a refusal after key lookup cannot satisfy this assertion.
    await rust.refuses('open', await input(altered, data), 'Verify::OpenFailed', name);
  }
  const opened = await rust.ok('open', { ...await input(header, ciphertext), scopeKey: b64(scopeKey) });
  equal(opened.sender, client.bundle.memberId, 'verified sender');
  equal(opened.content, canonicalizeJson(plaintext), 'canonical plaintext');
}

const cases: Case[] = [];
for (const blob of [false, true]) {
  const kind = `sealed v2 ${blob ? 'ciphertextRef' : 'inline'}`;
  cases.push([kind, RUST, rust => rustWrites(rust, blob)], [kind, TS, rust => tsWrites(rust, blob)]);
}
await runCases(cases);
