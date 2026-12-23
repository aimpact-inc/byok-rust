// Proves that the Rust and the TypeScript implementation of wire v9 read each other. The
// TypeScript side is the published SDK. The Rust side is `crates/byok-wire/examples/interop.rs`,
// one process per case. Every kind runs in both directions, and each direction also changes one
// byte and expects the refusal of the check that guards that byte.
//
// Every key is a throwaway test key, made for this run.

import {
  canonicalizeJson,
  deriveSealingKeyId,
  deviceAssertionSigningInput,
  deviceProofSigningInput,
  isCoreError,
  openProviderProvisioningSecret,
  parseDeviceAssertionEnvelope,
  parseDeviceProofEnvelope,
  parseProviderProvisioningRequest,
  parseTaskAssertionEnvelope,
  sealProviderProvisioningRequest,
  taskAssertionSigningInput,
  verifyDeviceAssertion,
  verifyTaskAssertion,
} from '@byok-sdk/core';
import {
  generateEcdhP256KeyPair,
  generateEcdhP256PrivateJwk,
  generateEd25519KeyPair,
  hpkeOpenBase,
  hpkeSealBase,
  importEcdhP256PrivateKeyJwk,
  randomBytes,
  sha256,
  signEd25519,
  verifyEd25519,
} from '@byok-sdk/core/crypto';
import {
  createClientDirectChannelSession,
  createHostDirectChannelSession,
  createPairingRequest,
  decodeQrPairingPayload,
  encodeQrPairingPayload,
  generateHostStaticKeyRecord,
  generatePairingSecret,
  generatePhoneIdentityKeyRecord,
  isDirectChannelError,
  openHostStaticKeys,
  openPhoneIdentityKeys,
  p256BytesToPublicJwk,
  p256PublicJwkToBytes,
  redeemPairingRequest,
  verifyPairingConfirmation,
} from '@byok-sdk/core/direct-channel';
import {
  applyMemberChainEntries,
  beginMemberKemRotation,
  computeClientPairingMac,
  computeDevicePairingMac,
  createMemberKeyBundle,
  deriveScopeKeyId,
  emptyMemberChainState,
  formatPairingInput,
  generateMemberKeyRecord,
  generatePairingVerificationSecret,
  generateScopeKey,
  memberApprovalCode,
  memberChainEntryHash,
  openMemberKeyRecord,
  openScopeKeyPackage,
  openSealedContent,
  parseMemberKeyBundle,
  parsePairingInput,
  sealContent,
  sealScopeKeyPackage,
  signMemberChainEntry,
  verifyClientPairingMac,
  verifyDevicePairingMac,
} from '@byok-sdk/core/sealed-payload';
import { createEnvelope, decodeEnvelope, encodeEnvelope } from '@byok-sdk/protocol';

const binary = process.argv[2];
if (!binary) throw new Error('usage: bun interop.ts <path of the interop example>');
/** Repeats the random bytes of the Rust side. WebCrypto takes no seed, so a failure prints inputs. */
const seed = process.env.INTEROP_SEED ?? b64(randomBytes(16));

function b64(bytes: Uint8Array): string {
  return Buffer.from(bytes).toString('base64url');
}

function unb64(text: string): Uint8Array<ArrayBuffer> {
  return new Uint8Array(Buffer.from(text, 'base64url'));
}

const utf8 = (text: string) => new TextEncoder().encode(text);
const id = () => b64(randomBytes(9));
const uuid = () => crypto.randomUUID();
const hash = () => `sha256:${Buffer.from(randomBytes(32)).toString('hex')}`;
/** Text that shows a difference in escaping, UTF-8 or canonical JSON. */
const awkwardText = () => `${id()} "\\/\n\t\u0001\u007f é 中 \u2028 \ud83d\ude00`;

/** Changes one character of base64url text, away from its end, where every bit counts. */
function flip(text: string, at = 5): string {
  return text.slice(0, at) + (text[at] === 'A' ? 'B' : 'A') + text.slice(at + 1);
}

function flipByte(bytes: Uint8Array, at: number): Uint8Array<ArrayBuffer> {
  const copy = new Uint8Array(bytes);
  copy[at]! ^= 1;
  return copy;
}

/** Replaces the one place where `from` stands in `text`. */
function replaceOnce(text: string, from: string, to: string): string {
  const parts = text.split(from);
  equal(parts.length, 2, `\`${from}\` must stand once in the text`);
  return parts.join(to);
}

function check(condition: unknown, what: string): asserts condition {
  if (!condition) throw new Error(what);
}

/** Compares values, not the order of the members of an object. */
function equal(actual: unknown, expected: unknown, what: string): void {
  const show = (value: unknown) =>
    value instanceof Uint8Array ? b64(value) : (JSON.stringify(value) ?? 'undefined');
  check(Bun.deepEquals(actual, expected), `${what}: got ${show(actual)}, expected ${show(expected)}`);
}

async function thrown(run: () => Promise<unknown>): Promise<unknown> {
  try {
    await run();
  } catch (error) {
    return error;
  }
  throw new Error('nothing was refused');
}

type Json = Record<string, any>;

class Rust {
  readonly transcript: string[] = [];
  private readonly child;
  private readonly lines: ReadableStreamDefaultReader<Uint8Array>;
  private buffered = '';
  private readonly decoder = new TextDecoder();

  constructor(private readonly ownSeed: string) {
    this.child = Bun.spawn([binary!], {
      env: { ...process.env, INTEROP_SEED: ownSeed },
      stdin: 'pipe',
      stdout: 'pipe',
      stderr: 'inherit',
    });
    this.lines = this.child.stdout.getReader();
  }

  private async answer(request: Json): Promise<Json> {
    this.log('->', request);
    this.child.stdin.write(`${JSON.stringify(request)}\n`);
    this.child.stdin.flush();
    while (!this.buffered.includes('\n')) {
      const { value, done } = await this.lines.read();
      check(!done, `the Rust process ended on \`${request.op}\``);
      this.buffered += this.decoder.decode(value, { stream: true });
    }
    const end = this.buffered.indexOf('\n');
    const answer = JSON.parse(this.buffered.slice(0, end));
    this.buffered = this.buffered.slice(end + 1);
    this.log('<-', answer);
    return answer;
  }

  private log(direction: string, value: Json) {
    const text = JSON.stringify(value);
    this.transcript.push(`${direction} ${text.length > 4000 ? `${text.slice(0, 4000)}… (${text.length})` : text}`);
  }

  async ok(op: string, args: Json = {}): Promise<any> {
    const answer = await this.answer({ op, ...args });
    check('ok' in answer, `Rust refused \`${op}\`: ${answer.err}`);
    return answer.ok;
  }

  async refuses(op: string, args: Json, kind: string): Promise<void> {
    const answer = await this.answer({ op, ...args });
    equal(answer.err, kind, `Rust on the changed input of \`${op}\``);
  }

  async close() {
    this.child.stdin.end();
    equal(await this.child.exited, 0, 'exit code of the Rust process');
  }
}

// ---------------------------------------------------------------------------------- HPKE

async function hpkeRustWrites(rust: Rust) {
  const pair = await generateEcdhP256KeyPair();
  const publicKey = await p256PublicJwkToBytes(pair.publicJwk);
  const [info, aad, plaintext] = [randomBytes(20), randomBytes(30), randomBytes(200)];
  const sealed = await rust.ok('hpke_seal', {
    recipient: b64(publicKey),
    info: b64(info),
    aad: b64(aad),
    plaintext: b64(plaintext),
  });
  const input = {
    recipientPrivateKey: pair.privateKey,
    recipientPublicKey: publicKey,
    enc: unb64(sealed.enc),
    info,
    aad,
    ciphertext: unb64(sealed.ciphertext),
  };
  equal(await hpkeOpenBase(input), plaintext, 'plaintext');
  const error = await thrown(() => hpkeOpenBase({ ...input, ciphertext: flipByte(input.ciphertext, 3) }));
  check(isCoreError(error) && error.code === 'sealed_secret_open_failed', `TS refused with ${error}`);
}

async function hpkeTsWrites(rust: Rust) {
  const { publicKey } = await rust.ok('hpke_recipient');
  const [info, aad, plaintext] = [randomBytes(20), randomBytes(30), randomBytes(200)];
  const sealed = await hpkeSealBase({ recipientPublicKey: unb64(publicKey), info, aad, plaintext });
  const input = { enc: b64(sealed.enc), info: b64(info), aad: b64(aad), ciphertext: b64(sealed.ciphertext) };
  equal((await rust.ok('hpke_open', input)).plaintext, b64(plaintext), 'plaintext');
  const changed = b64(flipByte(sealed.ciphertext, 3));
  await rust.refuses('hpke_open', { ...input, ciphertext: changed }, 'HpkeError::Open');
}

// ---------------------------------------------------------------------------------- direct channel

type Seal = (plaintext: Uint8Array) => Promise<Uint8Array>;
type Open = (frame: Uint8Array) => Promise<Uint8Array>;

/** A frame has a header of 32 bytes. The changed byte is in the ciphertext after it. */
const FRAME_BYTE = 40;

async function rustFramesToTs(rust: Rust, role: string, open: Open) {
  for (const size of [1, 65_536]) {
    const plaintext = randomBytes(size);
    const { frame } = await rust.ok('frame_seal', { role, plaintext: b64(plaintext) });
    const error = await thrown(() => open(flipByte(unb64(frame), FRAME_BYTE)));
    check(isDirectChannelError(error, 'decrypt_failed'), `TS refused with ${error}`);
    equal(await open(unb64(frame)), plaintext, 'frame plaintext');
  }
}

async function tsFramesToRust(rust: Rust, role: string, seal: Seal) {
  for (let turn = 0; turn < 2; turn += 1) {
    const plaintext = randomBytes(1 + turn * 3000);
    const frame = await seal(plaintext);
    const changed = b64(flipByte(frame, FRAME_BYTE));
    await rust.refuses('frame_open', { role, frame: changed }, 'direct_channel::Error::DecryptFailed');
    equal((await rust.ok('frame_open', { role, frame: b64(frame) })).plaintext, b64(plaintext), 'frame plaintext');
  }
}

const HOST_URL = 'https://host.test/byok';

async function rustHostSession(rust: Rust) {
  const { uri } = await rust.ok('host_new', { url: HOST_URL });
  const qr = await decodeQrPairingPayload(uri);
  const phoneKeys = await openPhoneIdentityKeys(await generatePhoneIdentityKeyRecord());
  const { request, pending } = await createPairingRequest({ qr, phoneKeys, phoneLabel: 'ts phone', issuedAtMs: Date.now() });
  const redeemed = await rust.ok('host_redeem', { message: JSON.stringify(request), nowMs: Date.now() });
  equal(redeemed.phoneKey, b64(phoneKeys.signingPublicKey), 'phone key');
  const { pairedHost } = await verifyPairingConfirmation({ pending, confirmation: JSON.parse(redeemed.message) });
  const phone = createClientDirectChannelSession({ pairedHost, phoneKeys });
  const challenge = await rust.ok('host_challenge', { nowMs: Date.now() });
  const hello = await phone.acceptChallenge({ challenge: JSON.parse(challenge.message) });
  const serverHello = await rust.ok('host_hello', {
    message: JSON.stringify(hello),
    nowMs: Date.now(),
    phoneKey: redeemed.phoneKey,
  });
  const confirm = await phone.acceptServerMessage(JSON.parse(serverHello.message));
  check(confirm.kind === 'client_confirm', 'client confirm');
  const activate = await rust.ok('host_confirm', { message: JSON.stringify(confirm.clientConfirm) });
  await phone.acceptActivation(JSON.parse(activate.message));
  return phone;
}

async function tsHostSession(rust: Rust) {
  const hostKeys = await openHostStaticKeys(await generateHostStaticKeyRecord());
  const pairingSecret = generatePairingSecret();
  const uri = await encodeQrPairingPayload({
    hostUrl: HOST_URL,
    hostSignPublicKey: hostKeys.signingPublicKey,
    hostKemPublicKey: hostKeys.kemPublicKey,
    pairingSecret,
  });
  const request = await rust.ok('phone_pair', { uri, nowMs: Date.now() });
  let phoneKey: Uint8Array | undefined;
  const redeemed = await redeemPairingRequest({
    request: JSON.parse(request.message),
    hostKeys,
    activeQr: { hostUrl: HOST_URL, pairingSecret, expiresAtMs: Date.now() + 60_000 },
    hostMetadata: {},
    nowMs: Date.now(),
    commitPairing: async (commit) => {
      phoneKey = commit.phoneSignPublicKey;
      return { ok: true, committedAtMs: Date.now() };
    },
  });
  check(redeemed.ok && phoneKey, `TS refused the pairing: ${JSON.stringify(redeemed)}`);
  await rust.ok('phone_finish', { message: JSON.stringify(redeemed.confirmation) });
  const host = createHostDirectChannelSession({ hostKeys });
  const hello = await rust.ok('phone_challenge', { message: JSON.stringify(host.createChallenge(Date.now())) });
  const answer = await host.acceptClientHello({
    clientHello: JSON.parse(hello.message),
    nowMs: Date.now(),
    lookupPhone: async () => ({ status: 'active', phoneSignPublicKey: phoneKey! }),
  });
  check(answer.ok && answer.kind === 'server_hello', 'server hello');
  const confirm = await rust.ok('phone_answer', { message: JSON.stringify(answer.serverHello) });
  const activated = await host.acceptClientConfirm({
    clientConfirm: JSON.parse(confirm.message),
    registerAndCheckFence: async () => ({ allowed: true }),
  });
  check(activated.ok && activated.kind === 'activated', 'activation');
  await rust.ok('phone_activation', { message: JSON.stringify(activated.serverActivate) });
  return host;
}

// ---------------------------------------------------------------------------------- what a device signs

const isoIn = (ms: number) => new Date(Date.now() + ms).toISOString();

function proofCase() {
  const body = randomBytes(100);
  return {
    body,
    async claims() {
      return {
        version: 1,
        tenantId: `tenant-${id()}`,
        productId: 'product-1',
        deviceId: `device-${id()}`,
        keyId: 'key-1',
        keyEpoch: 2,
        requestId: uuid(),
        operation: 'truth.write',
        resource: `truth/${id()}`,
        method: 'POST',
        path: '/v1/truth?x=1',
        bodySha256: `sha256:${Buffer.from(await sha256(body)).toString('hex')}`,
        bodySize: body.length,
        issuedAt: isoIn(0),
        nonce: b64(randomBytes(16)),
      };
    },
  };
}

function assertionClaims(extra: Json) {
  return {
    version: 1 as const,
    issuer: 'https://host.test',
    productId: 'product-1',
    deviceId: `device-${id()}`,
    audience: 'audience-1',
    jti: b64(randomBytes(16)),
    issuedAt: isoIn(0),
    expiresAt: isoIn(60_000),
    ...extra,
  };
}

const taskBindings = () => ({
  taskId: `task-${id()}`,
  agentRef: { agentId: 'agent-1', profileRevision: '3' },
  toolsetId: 'tools.basic',
});

function rustRow(claims: Json, publicKey: string) {
  return {
    tenantId: claims.tenantId ?? 'tenant-1',
    productId: claims.productId,
    deviceId: claims.deviceId,
    publicKey,
    keyId: claims.keyId ?? 'key-1',
    keyEpoch: claims.keyEpoch ?? 1,
  };
}

async function proofRustWrites(rust: Rust) {
  const { claims } = proofCase();
  const made = await rust.ok('proof_sign', { claims: await claims() });
  const verify = async (text: string) => {
    const envelope = parseDeviceProofEnvelope(JSON.parse(text));
    return verifyEd25519(made.publicKey, unb64(envelope.signature), deviceProofSigningInput(envelope.protected));
  };
  equal(await verify(made.envelope), true, 'signature');
  const nonce = JSON.parse(made.envelope).protected.nonce;
  equal(await verify(replaceOnce(made.envelope, nonce, flip(nonce))), false, 'signature of a changed claim');
}

async function proofTsWrites(rust: Rust) {
  const { body, claims } = proofCase();
  const protectedClaims = await claims();
  const pair = await generateEd25519KeyPair();
  const signature = await signEd25519(pair.privateKey, deviceProofSigningInput(protectedClaims as any));
  const envelope = JSON.stringify({
    schema: 'byok-device-proof-v1',
    algorithm: 'ed25519',
    protected: protectedClaims,
    signature: b64(signature),
  });
  const args = {
    envelope,
    request: {
      method: protectedClaims.method,
      path: protectedClaims.path,
      operation: protectedClaims.operation,
      resource: protectedClaims.resource,
      body: b64(body),
    },
    row: rustRow(protectedClaims, pair.publicKeyBase64Url),
    nowMs: Date.now(),
  };
  await rust.ok('proof_verify', args);
  const changed = replaceOnce(envelope, protectedClaims.nonce, flip(protectedClaims.nonce));
  await rust.refuses('proof_verify', { ...args, envelope: changed }, 'VerifyError::Signature');
}

const ASSERTIONS = {
  device: {
    bindings: () => ({}),
    parse: parseDeviceAssertionEnvelope,
    verify: verifyDeviceAssertion,
    signingInput: deviceAssertionSigningInput,
  },
  task: {
    bindings: taskBindings,
    parse: parseTaskAssertionEnvelope,
    verify: verifyTaskAssertion,
    signingInput: taskAssertionSigningInput,
  },
} as const;

async function assertionRustWrites(rust: Rust, lane: 'device' | 'task') {
  const { bindings, parse, verify } = ASSERTIONS[lane];
  const claims = assertionClaims(bindings());
  const made = await rust.ok(`${lane}_assertion_sign`, { claims });
  // `verify` answers `undefined` for every refusal, so the signature check reports itself.
  const run = async (text: string) => {
    let signatureHeld: boolean | undefined;
    const result = await verify(JSON.parse(text), {
      verifier: {
        verify: async (input) =>
          (signatureHeld = await verifyEd25519(input.publicKey, unb64(input.signature), input.signingInput)),
      },
      lookupDevice: () => ({ publicKeyJwkX: made.publicKey, revoked: false }),
      now: new Date(),
    });
    return { claims: result, signatureHeld };
  };
  const good = await run(made.envelope);
  equal(good.signatureHeld, true, 'signature');
  equal(canonicalizeJson(good.claims as any), canonicalizeJson(claims as any), 'claims');
  const changed = replaceOnce(made.envelope, claims.jti, flip(claims.jti));
  parse(JSON.parse(changed));
  equal(await run(changed), { signatureHeld: false }, 'a changed claim');
}

async function assertionTsWrites(rust: Rust, lane: 'device' | 'task') {
  const { bindings, signingInput } = ASSERTIONS[lane];
  const claims = assertionClaims(bindings());
  const pair = await generateEd25519KeyPair();
  const signature = await signEd25519(pair.privateKey, signingInput(claims as any));
  const envelope = JSON.stringify({
    schema: `byok-${lane}-assertion-v1`,
    algorithm: 'ed25519',
    protected: claims,
    signature: b64(signature),
  });
  const args = {
    envelope,
    expected: { issuer: claims.issuer, productId: claims.productId, audience: claims.audience },
    row: rustRow(claims, pair.publicKeyBase64Url),
    nowMs: Date.now(),
  };
  await rust.ok(`${lane}_assertion_verify`, args);
  const changed = replaceOnce(envelope, claims.jti, flip(claims.jti));
  await rust.refuses(`${lane}_assertion_verify`, { ...args, envelope: changed }, 'VerifyError::Signature');
}

// ---------------------------------------------------------------------------------- member chain

/** The entry that sets the policy of the scope. Its scope id is the changed byte. */
const POLICY_ENTRY = 2;

function changedChain(entries: string[], scopeId: string): string[] {
  return entries.map((entry, index) =>
    index === POLICY_ENTRY ? replaceOnce(entry, scopeId, flip(scopeId)) : entry,
  );
}

async function chainRustWrites(rust: Rust) {
  const tenantId = `tenant-${id()}`;
  const scopeId = `scope-${id()}`;
  const made = await rust.ok('chain_write', { tenantId, scopeId });
  const apply = (entries: string[]) =>
    applyMemberChainEntries(emptyMemberChainState(tenantId), entries.map((entry) => JSON.parse(entry)));
  const good = await apply(made.entries);
  check(good.ok, `TS refused the chain: ${JSON.stringify(good)}`);
  equal(made.entries.map((entry: string) => JSON.parse(entry).op), ['add', 'add', 'scope-policy', 'rotate', 'remove', 'shred'], 'ops');
  equal(good.state.head, made.head, 'head');
  equal(good.state.members.size, 1, 'members');
  equal([...good.state.shredded], [scopeId], 'shredded scopes');
  equal(
    await apply(changedChain(made.entries, scopeId)),
    { ok: false, reason: 'member_chain_signature_invalid', index: POLICY_ENTRY },
    'a changed entry',
  );
}

async function tsMember(tenantId: string, deviceId?: string) {
  const binding = deviceId === undefined ? { tenantId } : { tenantId, deviceId };
  const record = await generateMemberKeyRecord(binding);
  const keys = await openMemberKeyRecord(record);
  check(keys, 'key record');
  const bundle = await createMemberKeyBundle({
    signingPublicJwk: keys.signing.publicJwk,
    signingPrivateKey: keys.signing.privateKey,
    kemPublicJwk: keys.kem.publicJwk,
    kemEpoch: keys.kem.epoch,
    ...(deviceId === undefined ? {} : { deviceId }),
  });
  return { record, keys, bundle };
}

async function chainTsWrites(rust: Rust) {
  const tenantId = `tenant-${id()}`;
  const scopeId = `scope-${id()}`;
  const client = await tsMember(tenantId);
  const device = await tsMember(tenantId, 'device-1');
  const entries: string[] = [];
  let head: { seq: number; hash: string } | undefined;
  const append = async (op: string, subject: Json, signer: typeof client) => {
    const unsigned = {
      v: 1 as const,
      tenantId,
      seq: (head?.seq ?? 0) + 1,
      prev: head?.hash ?? null,
      op: op as any,
      subject,
      signer: signer.bundle.memberId,
    };
    entries.push(JSON.stringify(await signMemberChainEntry(unsigned, signer.keys.signing)));
    head = { seq: unsigned.seq, hash: await memberChainEntryHash(unsigned) };
  };
  await append('add', { member: client.bundle }, client);
  await append('add', { member: device.bundle }, client);
  await append(
    'scope-policy',
    {
      scopeId,
      categories: ['task-input', 'task-output'],
      members: [client.bundle.memberId, device.bundle.memberId].sort(),
    },
    client,
  );
  const rotating = await openMemberKeyRecord(await beginMemberKemRotation(device.record));
  check(rotating?.nextKem, 'next KEM key');
  const next = await createMemberKeyBundle({
    signingPublicJwk: rotating.signing.publicJwk,
    signingPrivateKey: rotating.signing.privateKey,
    kemPublicJwk: rotating.nextKem.publicJwk,
    kemEpoch: rotating.nextKem.epoch,
    deviceId: 'device-1',
  });
  await append(
    'rotate',
    { memberId: next.memberId, kemPublicJwk: next.kemPublicJwk, kemEpoch: next.kemEpoch, kemSig: next.kemSig },
    device,
  );
  await append('remove', { memberId: device.bundle.memberId }, client);
  await append('shred', { scopeId }, client);
  const applied = await rust.ok('chain_apply', { tenantId, entries });
  equal(applied, { head, members: [client.bundle.memberId] }, 'chain');
  await rust.refuses(
    'chain_apply',
    { tenantId, entries: changedChain(entries, scopeId) },
    `ChainError::ChainError { index: ${POLICY_ENTRY}, failure: Signature }`,
  );
}

// ---------------------------------------------------------------------------------- key packages

const scopeEpoch = () => ({ tenantId: `tenant-${id()}`, scopeId: `scope-${id()}`, epoch: 4 });

function changedPackage(text: string): string {
  const { ciphertext } = JSON.parse(text);
  return replaceOnce(text, ciphertext, flip(ciphertext));
}

async function packageRustWrites(rust: Rust) {
  const scope = scopeEpoch();
  const scopeKey = generateScopeKey();
  const recipient = await tsMember(scope.tenantId);
  const made = await rust.ok('package_wrap', { scope, scopeKey: b64(scopeKey), recipient: recipient.bundle });
  const sender = await parseMemberKeyBundle(made.sender);
  check(sender, 'TS refused the bundle of the sender');
  const open = (text: string) =>
    openScopeKeyPackage({
      package: JSON.parse(text),
      expected: scope,
      recipient: {
        memberId: recipient.bundle.memberId,
        kemPublicJwk: recipient.keys.kem.publicJwk,
        kemPrivateKey: recipient.keys.kem.privateKey,
        kemEpoch: recipient.keys.kem.epoch,
      },
      senderSigningPublicJwk: sender.signingPublicJwk,
    });
  const opened = await open(made.package);
  check(opened.ok, `TS refused the package: ${JSON.stringify(opened)}`);
  equal(opened.scopeKey, scopeKey, 'scope key');
  equal(await open(changedPackage(made.package)), { ok: false, reason: 'key_package_signature_invalid' }, 'a changed package');
}

async function packageTsWrites(rust: Rust) {
  const scope = scopeEpoch();
  const scopeKey = generateScopeKey();
  const { bundle } = await rust.ok('package_recipient', { tenantId: scope.tenantId });
  const recipient = await parseMemberKeyBundle(bundle);
  check(recipient, 'TS refused the bundle of the recipient');
  const sender = await tsMember(scope.tenantId);
  const made = JSON.stringify(
    await sealScopeKeyPackage({
      scopeKey,
      ...scope,
      recipient: { memberId: recipient.memberId, kemPublicJwk: recipient.kemPublicJwk, kemEpoch: recipient.kemEpoch },
      sender: { signingPublicJwk: sender.keys.signing.publicJwk, signingPrivateKey: sender.keys.signing.privateKey },
    }),
  );
  const args = { package: made, scope, sender: sender.bundle };
  equal((await rust.ok('package_open', args)).keyId, await deriveScopeKeyId(scopeKey), 'key id');
  await rust.refuses('package_open', { ...args, package: changedPackage(made) }, 'PackageError::Signature');
}

// ---------------------------------------------------------------------------------- sealed content

const MAX_CONTENT = 1024 * 1024;

function contentCase(size: number) {
  const taskId = `task-${id()}`;
  const steerId = uuid();
  const binding = {
    tenantId: `tenant-${id()}`,
    family: 'task.steer',
    direction: 'server-to-daemon' as const,
    identity: { taskId, steerId },
    deviceId: `device-${id()}`,
    agentRef: { agentId: 'agent-1', profileRevision: '3' },
    categories: ['task-input' as const],
    notAfter: null,
  };
  const plaintext = {
    text: awkwardText(),
    nested: { list: [1, -7, 9007199254740991, true, null, { [id()]: awkwardText() }] },
    fill: 'x'.repeat(size),
  };
  return {
    taskId,
    steerId,
    binding,
    plaintext,
    scopeKey: generateScopeKey(),
    scope: { id: `scope-${id()}`, epoch: 2 },
    chainHead: { seq: 7, hash: hash() },
  };
}

/** Over 262144 padded bytes a content leaves the message, and `ciphertextRef` names it. */
const SIZES = { inline: 500, blob: 400_000 };

async function contentRustWrites(rust: Rust, size: number) {
  const made = contentCase(size);
  const sealed = await rust.ok('seal', {
    binding: made.binding,
    content: canonicalizeJson(made.plaintext),
    scopeKey: b64(made.scopeKey),
    scopeId: made.scope.id,
    epoch: made.scope.epoch,
    chainHead: made.chainHead,
    messageId: uuid(),
    maxBytes: MAX_CONTENT,
  });
  const envelope = decodeEnvelope(sealed.envelope);
  check(envelope.type === 'task.steer', 'message type');
  const { steerId, sealed: member } = envelope.payload as Json;
  equal(steerId, made.steerId, 'steer id');
  const { ciphertext: inline, ciphertextRef, ...header } = member;
  equal(ciphertextRef === undefined, size === SIZES.inline, 'inline form');
  const ciphertext = unb64(inline ?? sealed.blob);
  if (ciphertextRef) {
    equal(ciphertextRef.size, ciphertext.length, 'blob size');
    equal(ciphertextRef.contentHash, `sha256:${Buffer.from(await sha256(ciphertext)).toString('hex')}`, 'blob hash');
  }
  const open = (bytes: Uint8Array) =>
    openSealedContent({
      header,
      ciphertext: bytes,
      scopeKey: made.scopeKey,
      binding: made.binding,
      sealing: { scopeId: made.scope.id, epoch: made.scope.epoch },
      maxContentLength: MAX_CONTENT,
    });
  const opened = await open(ciphertext);
  check(opened.ok, `TS refused the content: ${JSON.stringify(opened)}`);
  equal(canonicalizeJson(opened.plaintext), canonicalizeJson(made.plaintext), 'content');
  equal(await open(flipByte(ciphertext, 3)), { ok: false, reason: 'sealed_open_failed' }, 'a changed ciphertext');
}

async function contentTsWrites(rust: Rust, size: number) {
  const made = contentCase(size);
  const sealed = await sealContent({
    scopeKey: made.scopeKey,
    scope: made.scope,
    chainHead: made.chainHead,
    sender: (await tsMember(made.binding.tenantId)).bundle.memberId,
    category: 'task-input',
    binding: made.binding,
    plaintext: made.plaintext,
    maxContentLength: MAX_CONTENT,
  });
  const blob = size === SIZES.blob;
  const envelope = async (ciphertext: Uint8Array) => {
    const where = blob
      ? {
          ciphertextRef: {
            blobId: 'blob-1',
            contentHash: `sha256:${Buffer.from(await sha256(sealed.ciphertext)).toString('hex')}`,
            size: ciphertext.length,
            contentType: 'application/octet-stream',
          },
        }
      : { ciphertext: b64(ciphertext) };
    const payload = { steerId: made.steerId, sealed: { ...sealed.header, ...where } };
    return encodeEnvelope(createEnvelope('task.steer', payload as any, { taskId: made.taskId, seq: 1 }));
  };
  const args = async (ciphertext: Uint8Array) => ({
    envelope: await envelope(ciphertext),
    ...(blob ? { blob: b64(ciphertext) } : {}),
    binding: made.binding,
    scopeKey: b64(made.scopeKey),
    scopeId: made.scope.id,
    epoch: made.scope.epoch,
    maxBytes: MAX_CONTENT,
  });
  const opened = await rust.ok('open', await args(sealed.ciphertext));
  equal(opened.content, canonicalizeJson(made.plaintext), 'content');
  await rust.refuses('open', await args(flipByte(sealed.ciphertext, 3)), 'OpenError::OpenFailed');
}

// ---------------------------------------------------------------------------------- provider secrets

function providerCase() {
  return {
    header: {
      tenantId: `tenant-${id()}`,
      deviceId: `device-${id()}`,
      agentId: 'agent-1',
      requestId: uuid(),
      operationGeneration: 5,
      expectedProfile: { profileRef: 'profile-1', profileRevision: '3', profileHash: hash() },
      expectedEnrollmentRevision: 'enr.1',
      expectedPlacementRevision: 'place:2',
      issuedAt: isoIn(0),
      expiresAt: isoIn(60_000),
    },
    model: {
      providerKind: 'openai-compatible',
      modelId: 'model-1',
      piModel: { id: awkwardText(), window: 128000, flags: [true, null] },
      capabilities: ['chat', 'tool-use'],
    },
    secret: `test-secret-${b64(randomBytes(300))}`,
  };
}

function changedRequest(text: string): string {
  const { ciphertext } = JSON.parse(text).sealed;
  return replaceOnce(text, ciphertext, flip(ciphertext));
}

async function providerRustWrites(rust: Rust) {
  const { header, model, secret } = providerCase();
  const pair = await importEcdhP256PrivateKeyJwk(await generateEcdhP256PrivateJwk());
  const recipient = {
    keyId: await deriveSealingKeyId(pair.publicJwk),
    publicJwk: pair.publicJwk,
    privateKey: pair.privateKey,
  };
  const made = await rust.ok('provider_seal', {
    header,
    model,
    secret,
    recipient: b64(await p256PublicJwkToBytes(pair.publicJwk)),
  });
  const open = (text: string) =>
    openProviderProvisioningSecret({ request: parseProviderProvisioningRequest(JSON.parse(text)), recipient });
  equal(await open(made.request), secret, 'secret');
  const changed = changedRequest(made.request);
  parseProviderProvisioningRequest(JSON.parse(changed));
  const error = await thrown(() => open(changed));
  check(isCoreError(error) && error.code === 'sealed_secret_open_failed', `TS refused with ${error}`);
}

async function providerTsWrites(rust: Rust) {
  const { header, model, secret } = providerCase();
  const { publicKey } = await rust.ok('provider_recipient');
  const publicJwk = await p256BytesToPublicJwk(unb64(publicKey));
  const request = JSON.stringify(
    await sealProviderProvisioningRequest({
      header: { ...header, operation: 'configure' },
      config: { operation: 'configure', agentId: header.agentId, ...model } as any,
      recipient: { keyId: await deriveSealingKeyId(publicJwk), publicJwk },
      secret,
    }),
  );
  equal((await rust.ok('provider_open', { request })).secret, secret, 'secret');
  await rust.refuses('provider_open', { request: changedRequest(request) }, 'ProvisioningError::Open');
}

// ---------------------------------------------------------------------------------- pairing and approval

async function pairingRustWrites(rust: Rust) {
  const tenantId = `tenant-${id()}`;
  const deviceId = `device-${id()}`;
  const pairingCode = `code.${id()}`;
  const chainHead = { seq: 2, hash: hash() };
  const made = await rust.ok('pairing_write', { tenantId, deviceId, pairingCode, chainHead });
  const input = parsePairingInput(made.input);
  equal(input.pairingCode, pairingCode, 'pairing code');
  const device = await parseMemberKeyBundle(made.deviceBundle);
  const client = await parseMemberKeyBundle(made.clientBundle);
  check(device && client, 'TS refused a bundle');
  const deviceHolds = (mac: string) => verifyDevicePairingMac(input.pv, { tenantId, deviceId, member: device }, mac);
  const clientHolds = (mac: string) => verifyClientPairingMac(input.pv, { member: client, chainHead }, mac);
  equal(await deviceHolds(made.deviceMac), true, 'device MAC');
  equal(await clientHolds(made.clientMac), true, 'client MAC');
  equal(await deviceHolds(flip(made.deviceMac)), false, 'a changed device MAC');
  equal(await clientHolds(flip(made.clientMac)), false, 'a changed client MAC');
}

async function pairingTsWrites(rust: Rust) {
  const tenantId = `tenant-${id()}`;
  const deviceId = `device-${id()}`;
  const pairingCode = `code.${id()}`;
  const chainHead = { seq: 2, hash: hash() };
  const pv = generatePairingVerificationSecret();
  const device = (await tsMember(tenantId, deviceId)).bundle;
  const client = (await tsMember(tenantId)).bundle;
  const args = {
    tenantId,
    deviceId,
    chainHead,
    input: formatPairingInput(pairingCode, pv),
    deviceBundle: device,
    deviceMac: await computeDevicePairingMac(pv, { tenantId, deviceId, member: device }),
    clientBundle: client,
    clientMac: await computeClientPairingMac(pv, { member: client, chainHead }),
  };
  equal(await rust.ok('pairing_verify', args), { client: true, device: true, pairingCode }, 'MACs');
  const changed = { ...args, deviceMac: flip(args.deviceMac), clientMac: flip(args.clientMac) };
  equal(await rust.ok('pairing_verify', changed), { client: false, device: false, pairingCode }, 'changed MACs');
}

// An approval code has no refusal: two people compare it. A changed input gives another code.

async function approvalRustWrites(rust: Rust) {
  const tenantId = `tenant-${id()}`;
  const made = await rust.ok('approval_keys', { tenantId });
  const first = await p256BytesToPublicJwk(unb64(made.first));
  const second = await p256BytesToPublicJwk(unb64(made.second));
  equal(await memberApprovalCode(tenantId, second, first), made.code, 'approval code');
  check((await memberApprovalCode(flip(tenantId, 8), first, second)) !== made.code, 'the code of a changed tenant');
}

async function approvalTsWrites(rust: Rust) {
  const tenantId = `tenant-${id()}`;
  const keys = [await tsMember(tenantId), await tsMember(tenantId)].map((member) => member.keys.signing.publicJwk);
  const [first, second] = await Promise.all(keys.map(async (jwk) => b64(await p256PublicJwkToBytes(jwk))));
  const code = await memberApprovalCode(tenantId, keys[0]!, keys[1]!);
  equal((await rust.ok('approval_code', { tenantId, first: second, second: first })).code, code, 'approval code');
  const changed = await rust.ok('approval_code', { tenantId: flip(tenantId, 8), first, second });
  check(changed.code !== code, 'the code of a changed tenant');
}

// ---------------------------------------------------------------------------------- run

const RUST = 'Rust -> TS';
const TS = 'TS -> Rust';

const cases: [kind: string, direction: string, run: (rust: Rust) => Promise<unknown>][] = [
  ['HPKE ciphertext', RUST, hpkeRustWrites],
  ['HPKE ciphertext', TS, hpkeTsWrites],
  ['direct channel frame, Rust host', RUST, async (rust) => {
    const phone = await rustHostSession(rust);
    await rustFramesToTs(rust, 'host', (frame) => phone.openFrame(frame));
  }],
  ['direct channel frame, Rust host', TS, async (rust) => {
    const phone = await rustHostSession(rust);
    await tsFramesToRust(rust, 'host', (plaintext) => phone.sealFrame(plaintext));
  }],
  ['direct channel frame, Rust phone', RUST, async (rust) => {
    const host = await tsHostSession(rust);
    await rustFramesToTs(rust, 'phone', (frame) => host.openFrame(frame));
  }],
  ['direct channel frame, Rust phone', TS, async (rust) => {
    const host = await tsHostSession(rust);
    await tsFramesToRust(rust, 'phone', (plaintext) => host.sealFrame(plaintext));
  }],
  ['device proof', RUST, proofRustWrites],
  ['device proof', TS, proofTsWrites],
  ['device assertion', RUST, (rust) => assertionRustWrites(rust, 'device')],
  ['device assertion', TS, (rust) => assertionTsWrites(rust, 'device')],
  ['task assertion', RUST, (rust) => assertionRustWrites(rust, 'task')],
  ['task assertion', TS, (rust) => assertionTsWrites(rust, 'task')],
  ['member chain', RUST, chainRustWrites],
  ['member chain', TS, chainTsWrites],
  ['key package', RUST, packageRustWrites],
  ['key package', TS, packageTsWrites],
  ['sealed task content, inline', RUST, (rust) => contentRustWrites(rust, SIZES.inline)],
  ['sealed task content, inline', TS, (rust) => contentTsWrites(rust, SIZES.inline)],
  ['sealed task content, by reference', RUST, (rust) => contentRustWrites(rust, SIZES.blob)],
  ['sealed task content, by reference', TS, (rust) => contentTsWrites(rust, SIZES.blob)],
  ['provider secret', RUST, providerRustWrites],
  ['provider secret', TS, providerTsWrites],
  ['pairing MACs', RUST, pairingRustWrites],
  ['pairing MACs', TS, pairingTsWrites],
  ['approval code', RUST, approvalRustWrites],
  ['approval code', TS, approvalTsWrites],
];

let failed = 0;
for (const [kind, direction, run] of cases) {
  const ownSeed = `${seed}/${kind}/${direction}`;
  const rust = new Rust(ownSeed);
  try {
    await run(rust);
    await rust.close();
    console.log(`ok    ${direction}  ${kind}`);
  } catch (error) {
    failed += 1;
    console.log(`FAIL  ${direction}  ${kind}`);
    console.log(error);
    console.log(`INTEROP_SEED=${seed}`);
    console.log(rust.transcript.join('\n'));
  }
}
console.log(`${cases.length - failed} of ${cases.length} passed, INTEROP_SEED=${seed}`);
process.exit(failed === 0 ? 0 : 1);
