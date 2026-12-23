// Writes sealed-cases-v1.json: inputs that differ from a valid one in one rule, with the verdict
// of the TypeScript SDK. README.md says how to run it. A forged input is signed and sealed like a
// valid one, so nothing but the named rule can refuse it.
import { createECDH, createHash } from 'node:crypto';
import { writeFileSync } from 'node:fs';
import { pathToFileURL } from 'node:url';

const [checkout] = process.argv.slice(2);
if (checkout === undefined) throw new Error('usage: bun generate-sealed-cases.ts <byok-sdk checkout>');
const load = (name: string): Promise<any> => import(pathToFileURL(`${checkout}/packages/core/src/${name}.ts`).href);
const [json, hpke, webcrypto, primitives, bundles, chain, walk, pairing, records, scopeKeys, contents, blobs, provider] = await Promise.all([
  load('attestation'), load('hpke'), load('webcrypto'), load('sealed-payload/primitives'), load('sealed-payload/member-bundle'),
  load('sealed-payload/member-chain'), load('sealed-payload/member-chain-walk'), load('sealed-payload/pairing-verification'),
  load('sealed-payload/member-key-record'), load('sealed-payload/scope-key'), load('sealed-payload/sealed-content'),
  load('sealed-payload/sealed-blob'), load('sealed-provider-secret'),
]);
const { utf8, concat, encodeBase64Url: b64, hmacSha256, ecdsaSign } = primitives;
const canonical = json.canonicalizeJson as (value: unknown) => string;
const digest = (bytes: Uint8Array | string) => createHash('sha256').update(bytes).digest();
const hash = (text: string) => `sha256:${digest(text).toString('hex')}`;
const clone = <T>(value: T): T => structuredClone(value);
const text = (value: unknown) => JSON.stringify(value);

/** `value` with one JSON pointer set, or removed when `to` is `undefined`. */
function patched(value: any, pointer: string, to: unknown): any {
  const out = clone(value);
  const path = pointer.slice(1).split('/');
  const last = path.pop()!;
  const parent = path.reduce((node, key) => node[key], out);
  if (to === undefined) delete parent[last];
  else parent[last] = to;
  return out;
}

// ---------------------------------------------------------------------------
// Members. Every key comes from a public label and is a test value only.
// ---------------------------------------------------------------------------

async function keyPair(label: string, use: 'sign' | 'kem') {
  const ecdh = createECDH('prime256v1');
  ecdh.setPrivateKey(digest(`byok-rust test key ${label}`));
  const point = ecdh.getPublicKey();
  const publicJwk = { kty: 'EC', crv: 'P-256', x: b64(point.subarray(1, 33)), y: b64(point.subarray(33)) };
  const jwk = { ...publicJwk, d: b64(digest(`byok-rust test key ${label}`)) };
  const { privateKey } = await (use === 'sign' ? webcrypto.importEcdsaP256PrivateKeyJwk(jwk) : webcrypto.importEcdhP256PrivateKeyJwk(jwk));
  return { publicJwk, jwk, privateKey };
}

async function member(label: string, deviceId?: string) {
  const signing = await keyPair(`${label} signing`, 'sign');
  const kem = await keyPair(`${label} kem`, 'kem');
  const bundle = await bundles.createMemberKeyBundle({
    signingPublicJwk: signing.publicJwk, signingPrivateKey: signing.privateKey, kemPublicJwk: kem.publicJwk, kemEpoch: 1,
    ...(deviceId === undefined ? {} : { deviceId }),
  });
  const record = canonical({
    v: 1, tenantId: 'tenant-1', ...(deviceId === undefined ? {} : { deviceId }), signingJwk: signing.jwk, kemEpoch: 1, kemJwk: kem.jwk,
  });
  return { id: bundle.memberId as string, signing, kem, bundle, record };
}
type Member = Awaited<ReturnType<typeof member>>;

const client = await member('client');
const device = await member('device', 'device-1');
const stranger = await member('stranger', 'device-2');
const nextKem = await keyPair('device next kem', 'kem');

const signRaw = (signer: Member, domain: string, value: unknown): Promise<string> =>
  ecdsaSign(signer.signing.publicJwk, signer.signing.privateKey, concat(utf8(domain), utf8(canonical(value))));

const kemSig = (signer: Member, jwk: any, kemEpoch: unknown, memberId = signer.id) =>
  signRaw(signer, 'byok-member-kem-v1\n', { memberId, kemPublicKey: { x: jwk.x, y: jwk.y }, kemEpoch });

// ---------------------------------------------------------------------------
// Bundles
// ---------------------------------------------------------------------------

const offCurve = { ...device.kem.publicJwk, y: device.kem.publicJwk.x };
const bundleCases: any[] = [];
async function bundleCase(name: string, value: unknown) {
  const raw = typeof value === 'string' ? value : text(value);
  bundleCases.push({ name, text: raw, accepted: (await bundles.parseMemberKeyBundle(JSON.parse(raw))) !== undefined });
}
const edit = (pointer: string, to: unknown) => patched(device.bundle, pointer, to);
await bundleCase('device', device.bundle);
await bundleCase('client', client.bundle);
await bundleCase('kem epoch as 1.0', text(device.bundle).replace('"kemEpoch":1', '"kemEpoch":1.0'));
await bundleCase('version 2', edit('/v', 2));
await bundleCase('version as text', edit('/v', '1'));
await bundleCase('unknown field', edit('/extra', true));
await bundleCase('id of another member', edit('/memberId', client.id));
await bundleCase('id of another member, signed', { ...device.bundle, memberId: client.id, kemSig: await kemSig(device, device.kem.publicJwk, 1, client.id) });
await bundleCase('signing key is the KEM key', { ...device.bundle, kemPublicJwk: device.signing.publicJwk, kemSig: await kemSig(device, device.signing.publicJwk, 1) });
await bundleCase('KEM key off the curve', { ...device.bundle, kemPublicJwk: offCurve, kemSig: await kemSig(device, offCurve, 1) });
await bundleCase('signing key off the curve', edit('/signingPublicJwk', offCurve));
await bundleCase('KEM key of another member', edit('/kemPublicJwk', client.kem.publicJwk));
await bundleCase('signature of another member', edit('/kemSig', client.bundle.kemSig));
await bundleCase('signature of 63 bytes', edit('/kemSig', b64(new Uint8Array(63))));
await bundleCase('another epoch than signed', edit('/kemEpoch', 2));
await bundleCase('epoch 0', { ...device.bundle, kemEpoch: 0, kemSig: await kemSig(device, device.kem.publicJwk, 0) });
// The canonicalizer refuses 2 ** 53, so its digits go into the signed text by hand.
const unsafeEpoch = canonical({ memberId: device.id, kemPublicKey: { x: device.kem.publicJwk.x, y: device.kem.publicJwk.y }, kemEpoch: 1 }).replace('"kemEpoch":1', `"kemEpoch":${2 ** 53}`);
await bundleCase('epoch over the safe integers', {
  ...device.bundle, kemEpoch: 2 ** 53, kemSig: await ecdsaSign(device.signing.publicJwk, device.signing.privateKey, utf8(`byok-member-kem-v1\n${unsafeEpoch}`)),
});
await bundleCase('empty device id', edit('/deviceId', ''));
await bundleCase('device id null', edit('/deviceId', null));
await bundleCase('private member in a key', edit('/kemPublicJwk/d', device.kem.jwk.d));
await bundleCase('key type', edit('/kemPublicJwk/kty', 'OKP'));
await bundleCase('curve', edit('/kemPublicJwk/crv', 'P-384'));
await bundleCase('coordinate with loose bits', edit('/kemPublicJwk/x', loose(device.kem.publicJwk.x)));
await bundleCase('key as an array', edit('/kemPublicJwk', ['EC', 'P-256', device.kem.publicJwk.x, device.kem.publicJwk.y]));
await bundleCase('no signature', edit('/kemSig', undefined));
await bundleCase('an array', [device.bundle]);

/** The same bytes for a lenient decoder: the unused bits of the last character are set. */
function loose(value: string): string {
  const alphabet = 'ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_';
  return value.slice(0, -1) + alphabet[alphabet.indexOf(value.at(-1)!) + 1];
}

// ---------------------------------------------------------------------------
// Chains
// ---------------------------------------------------------------------------

const CHAIN = 'byok-member-chain-v1\n';
async function entry(after: any, signer: Member, op: string, subject: unknown, fields: object = {}): Promise<any> {
  const unsigned = { v: 1, tenantId: 'tenant-1', seq: (after?.seq ?? 0) + 1, prev: after === undefined ? null : entryHash(after), op, subject, signer: signer.id, ...fields };
  return { ...unsigned, sig: await signRaw(signer, CHAIN, unsigned) };
}
function entryHash({ sig: _sig, ...unsigned }: any): string {
  return hash(CHAIN + canonical(unsigned));
}
const rotation = async (of: Member, jwk: any, kemEpoch: unknown) => ({ memberId: of.id, kemPublicJwk: jwk, kemEpoch, kemSig: await kemSig(of, jwk, kemEpoch) });
const sorted = (...of: Member[]) => of.map(({ id }) => id).sort();

const add = { member: device.bundle };
const genesis = await entry(undefined, client, 'add', { member: client.bundle });
const added = await entry(genesis, client, 'add', add);
const policy = await entry(added, client, 'scope-policy', { scopeId: 'scope-1', categories: ['task-input', 'task-output'], members: sorted(client, device) });
const removed = await entry(added, client, 'remove', { memberId: device.id });
const clientOnly = await entry(added, client, 'scope-policy', { scopeId: 'scope-1', categories: ['task-input'], members: [client.id] });
const shredded = await entry(policy, client, 'shred', { scopeId: 'scope-1' });
const states: Record<string, any[]> = {
  empty: [], genesis: [genesis], added: [genesis, added], removed: [genesis, added, removed], policy: [genesis, added, policy],
  clientOnly: [genesis, added, clientOnly], shredded: [genesis, added, policy, shredded],
};

const chainCases: any[] = [];
async function chainCase(name: string, after: string, ...entries: any[]) {
  const texts = entries.map((value) => (typeof value === 'string' ? value : text(value)));
  const start = await walk.applyMemberChainEntries(walk.emptyMemberChainState('tenant-1'), states[after]!);
  if (!start.ok) throw new Error(`${after}: ${start.reason}`);
  const result = await walk.applyMemberChainEntries(start.state, texts.map((value) => JSON.parse(value)));
  chainCases.push({
    name, after, entries: texts,
    ...(result.ok ? { head: result.state.head, members: [...result.state.members.keys()].sort() } : { failure: result.reason, index: result.index }),
  });
}
const last = (state: string) => states[state]!.at(-1);
/** One entry after `state` that only its subject, op or signer can make wrong. */
const step = async (name: string, state: string, signer: Member, op: string, subject: unknown, fields: object = {}) =>
  chainCase(name, state, await entry(last(state), signer, op, subject, fields));

await chainCase('every op', 'empty', genesis, added, policy, await entry(policy, device, 'rotate', await rotation(device, nextKem.publicJwk, 2)));
await chainCase('shred', 'policy', shredded);
await step('a member removes itself', 'added', device, 'remove', { memberId: device.id });
await step('policy of one category', 'added', device, 'scope-policy', { scopeId: 's', categories: ['memory-projection'], members: [device.id] });
await chainCase('seq as 2.0', 'genesis', text(added).replace('"seq":2', '"seq":2.0'));
await chainCase('the last of three is bad', 'empty', genesis, added, patched(removed, '/sig', added.sig));

await chainCase('not an object', 'genesis', '"entry"');
await chainCase('an array', 'genesis', text(Object.values(added)));
await chainCase('signer of 42 characters', 'genesis', patched(added, '/signer', client.id.slice(1)));
await chainCase('no signature', 'genesis', patched(added, '/sig', undefined));
await chainCase('signature with loose bits', 'genesis', patched(added, '/sig', loose(added.sig)));
await chainCase('signature of another entry', 'genesis', patched(added, '/sig', genesis.sig));
await chainCase('unsigned change', 'genesis', patched(added, '/subject/member', stranger.bundle));
await step('unknown field', 'genesis', client, 'add', add, { extra: 1 });
await step('version 2', 'genesis', client, 'add', add, { v: 2 });
await step('empty tenant', 'genesis', client, 'add', add, { tenantId: '' });
await step('unknown op', 'genesis', client, 'promote', add);
await step('seq 0', 'genesis', client, 'add', add, { seq: 0 });
await step('seq 1 with prev', 'genesis', client, 'add', add, { seq: 1 });
await step('seq 2 without prev', 'genesis', client, 'add', add, { prev: null });
await step('prev in upper case', 'genesis', client, 'add', add, { prev: entryHash(genesis).toUpperCase().replace('SHA', 'sha') });
await step('subject is an array', 'genesis', client, 'add', [device.bundle]);
await chainCase('subject with a fraction', 'genesis', patched(added, '/subject/extra', 1.5));
await step('another tenant', 'genesis', client, 'add', add, { tenantId: 'tenant-2' });
await step('a gap', 'genesis', client, 'add', add, { seq: 3 });
await step('another prev', 'genesis', client, 'add', add, { prev: hash('another') });
await chainCase('the same entry twice', 'genesis', added, added);

await step('signer is not a member', 'genesis', stranger, 'add', { member: stranger.bundle });
await step('signer was removed', 'removed', device, 'add', { member: stranger.bundle });
await step('first entry adds another member', 'empty', client, 'add', add);
await step('first entry is not add', 'empty', client, 'shred', { scopeId: 'scope-1' });
await step('first entry with a bad bundle', 'empty', client, 'add', { member: { ...client.bundle, kemSig: device.bundle.kemSig } });
await step('first entry with another subject field', 'empty', client, 'add', { member: client.bundle, extra: 1 });
await step('first entry of another tenant', 'empty', client, 'add', { member: client.bundle }, { tenantId: 'tenant-2' });

await step('add a current member', 'added', client, 'add', add);
await step('add a removed member', 'removed', client, 'add', add);
await step('add a bad bundle', 'genesis', client, 'add', { member: { ...device.bundle, kemEpoch: 2 } });
await step('add with an unknown field', 'genesis', client, 'add', { ...add, extra: 1 });
await step('remove a stranger', 'added', client, 'remove', { memberId: stranger.id });
await step('remove the last member', 'removed', client, 'remove', { memberId: client.id });
await step('remove with an unknown field', 'added', client, 'remove', { memberId: device.id, extra: 1 });
await step('rotate another member', 'added', client, 'rotate', await rotation(device, nextKem.publicJwk, 2));
await step('rotate over an epoch', 'added', device, 'rotate', await rotation(device, nextKem.publicJwk, 3));
await step('rotate to the current epoch', 'added', device, 'rotate', await rotation(device, nextKem.publicJwk, 1));
await step('rotate to the current key', 'added', device, 'rotate', await rotation(device, device.kem.publicJwk, 2));
await step('rotate to the signing key', 'added', device, 'rotate', await rotation(device, device.signing.publicJwk, 2));
await step('rotate off the curve', 'added', device, 'rotate', await rotation(device, offCurve, 2));
await step('rotate without the own signature', 'added', device, 'rotate', { ...(await rotation(device, nextKem.publicJwk, 2)), kemSig: device.bundle.kemSig });
await step('rotate with an unknown field', 'added', device, 'rotate', { ...(await rotation(device, nextKem.publicJwk, 2)), extra: 1 });
const scope = { scopeId: 'scope-2', categories: ['task-input', 'task-output'], members: sorted(client, device) };
for (const [name, change] of Object.entries({
  'empty scope id': { scopeId: '' },
  'no categories': { categories: [] },
  'unknown category': { categories: ['task-input', 'task-secret'] },
  'categories out of order': { categories: ['task-output', 'task-input'] },
  'category twice': { categories: ['task-input', 'task-input'] },
  'no members': { members: [] },
  'members out of order': { members: sorted(client, device).reverse() },
  'member twice': { members: [client.id, client.id] },
  'member is a stranger': { members: sorted(client, stranger) },
  'unknown field in a policy': { extra: 1 },
})) await step(name, 'added', client, 'scope-policy', { ...scope, ...change });
await step('policy for a shredded scope', 'shredded', client, 'scope-policy', { ...scope, scopeId: 'scope-1' });
await step('new scope without its signer', 'added', client, 'scope-policy', { ...scope, members: [device.id] });
await step('scope changed from outside', 'clientOnly', device, 'scope-policy', { ...scope, scopeId: 'scope-1' });
await step('scope shredded from outside', 'clientOnly', device, 'shred', { scopeId: 'scope-1' });
await step('shred an unknown scope', 'added', client, 'shred', { scopeId: 'scope-2' });
await step('shred twice', 'shredded', client, 'shred', { scopeId: 'scope-1' });
await step('shred with an unknown field', 'policy', client, 'shred', { scopeId: 'scope-1', extra: 1 });

const anchorCases: any[] = [];
async function anchorCase(name: string, change: object = {}) {
  const input = { tenantId: 'tenant-1', entries: states.policy!, self: device.bundle, approver: client.signing.publicJwk, ...change } as any;
  const result = await walk.verifyMemberChainFromAnchor({ ...input, approverSigningPublicJwk: input.approver });
  const { entries, ...rest } = input;
  anchorCases.push({ name, ...rest, entries: entries.map(text), ...(result.ok ? { anchorSeq: result.anchorSeq } : { failure: result.reason }) });
}
await anchorCase('no authenticated head');
await anchorCase('the head after the add', { authenticatedHead: { seq: 2, hash: entryHash(added) } });
await anchorCase('another head hash', { authenticatedHead: { seq: 2, hash: entryHash(genesis) } });
await anchorCase('a later head', { authenticatedHead: { seq: 3, hash: entryHash(policy) } });
await anchorCase('another approver', { approver: stranger.signing.publicJwk });
await anchorCase('this member approves itself', { approver: device.signing.publicJwk });
await anchorCase('never added', { self: stranger.bundle });
await anchorCase('another KEM key than approved', { self: { ...device.bundle, kemPublicJwk: nextKem.publicJwk, kemSig: await kemSig(device, nextKem.publicJwk, 1) } });
await anchorCase('empty chain', { entries: [] });
await anchorCase('a bad entry after the anchor', { entries: [genesis, added, patched(policy, '/sig', added.sig)] });
await anchorCase('another tenant', { tenantId: 'tenant-2' });

// ---------------------------------------------------------------------------
// Key records and pairing
// ---------------------------------------------------------------------------

const recordCases: any[] = [];
async function recordCase(name: string, raw: string) {
  recordCases.push({ name, text: raw, accepted: (await records.openMemberKeyRecord(raw)) !== undefined });
}
const recordEdit = (pointer: string, to: unknown) => canonical(patched(JSON.parse(device.record), pointer, to));
await recordCase('device', device.record);
await recordCase('client', client.record);
await recordCase('pending rotation', recordEdit('/nextKem', { epoch: 2, jwk: nextKem.jwk }));
await recordCase('white space', device.record.replace(':', ': '));
await recordCase('another key order', text({ v: 1, ...patched(JSON.parse(device.record), '/v', undefined) }));
await recordCase('version 2', recordEdit('/v', 2));
await recordCase('unknown field', recordEdit('/extra', 1));
await recordCase('empty tenant', recordEdit('/tenantId', ''));
await recordCase('empty device id', recordEdit('/deviceId', ''));
await recordCase('device id null', recordEdit('/deviceId', null));
await recordCase('epoch 0', recordEdit('/kemEpoch', 0));
await recordCase('signing scalar of another key', recordEdit('/signingJwk/d', client.signing.jwk.d));
await recordCase('KEM scalar of another key', recordEdit('/kemJwk/d', client.kem.jwk.d));
await recordCase('next scalar of another key', recordEdit('/nextKem', { epoch: 2, jwk: { ...nextKem.jwk, d: client.kem.jwk.d } }));
await recordCase('scalar 0', recordEdit('/kemJwk/d', 'A'.repeat(43)));
await recordCase('unknown field in a key', recordEdit('/kemJwk/use', 'enc'));
await recordCase('curve', recordEdit('/kemJwk/crv', 'P-384'));
await recordCase('next epoch over a gap', recordEdit('/nextKem', { epoch: 3, jwk: nextKem.jwk }));
await recordCase('next key null', recordEdit('/nextKem', null));
await recordCase('one key for both uses', recordEdit('/kemJwk', device.signing.jwk));

const pv = digest('byok-rust test pairing secret').subarray(0, 16);
const pvText = pairing.encodePairingVerificationSecret(pv) as string;
const pairingInputs = [
  `code.${pvText}`, `code.${pvText.toLowerCase()}`, `a.b.${pvText}`, pvText, `.${pvText}`, 'code.', `code.${pvText.slice(1)}`, `code.${pvText}A`,
  `code.${pvText.slice(0, -1)}${String.fromCharCode(pvText.charCodeAt(25) + 1)}`, `code.1${pvText.slice(1)}`, `code.\u017f${pvText.slice(1)}`, `code.${pvText} `,
].map((input) => {
  try {
    const { pairingCode, pv: secret } = pairing.parsePairingInput(input);
    return { text: input, pairingCode, pv: Buffer.from(secret).toString('hex') };
  } catch {
    return { text: input };
  }
});

const head = { seq: 2, hash: entryHash(added) };
const deviceMac = await pairing.computeDevicePairingMac(pv, { tenantId: 'tenant-1', deviceId: 'device-1', member: device.bundle });
const clientMac = await pairing.computeClientPairingMac(pv, { member: client.bundle, chainHead: head });
// The SDK refuses to write a MAC for the wrong side, so these are written here.
const macRaw = async (domain: string, input: unknown): Promise<string> => b64(await hmacSha256(pv, utf8(domain + canonical(input))));
const wrongDevice = (deviceId: string, of: Member) => macRaw(pairing.DEVICE_PAIRING_MAC_DOMAIN, { tenantId: 'tenant-1', deviceId, member: of.bundle });
if (await wrongDevice('device-1', device) !== deviceMac) throw new Error('the forged MAC has another input than the SDK');
const macCases: any[] = [];
for (const [name, change] of Object.entries<any>({
  device: {}, 'device: tenant': { tenantId: 'tenant-2' }, 'device: id': { deviceId: 'device-2', mac: await wrongDevice('device-2', device) }, 'device: bundle': { member: stranger.bundle, deviceId: 'device-2' },
  'device: client bundle': { member: client.bundle, mac: await wrongDevice('device-1', client) }, 'device: MAC of the client': { mac: clientMac }, 'device: loose bits': { mac: loose(deviceMac) }, 'device: short MAC': { mac: deviceMac.slice(1) },
})) {
  const { mac, ...input } = { tenantId: 'tenant-1', deviceId: 'device-1', member: device.bundle, mac: deviceMac, ...change };
  macCases.push({ name, ...input, mac, accepted: await pairing.verifyDevicePairingMac(pv, input, mac) });
}
for (const [name, change] of Object.entries<any>({
  client: {}, 'client: bundle': { member: { ...client.bundle, kemEpoch: 2, kemSig: await kemSig(client, client.kem.publicJwk, 2) } }, 'client: seq': { chainHead: { ...head, seq: 3 } },
  'client: hash': { chainHead: { ...head, hash: hash('another') } }, 'client: device bundle': { member: device.bundle, mac: await macRaw(pairing.CLIENT_PAIRING_MAC_DOMAIN, { member: device.bundle, chainHead: head }) }, 'client: MAC of the device': { mac: deviceMac },
})) {
  const { mac, ...input } = { member: client.bundle, chainHead: head, mac: clientMac, ...change };
  macCases.push({ name, ...input, mac, accepted: await pairing.verifyClientPairingMac(pv, input, mac) });
}

// ---------------------------------------------------------------------------
// Key packages
// ---------------------------------------------------------------------------

const scopeKey = digest('byok-rust test scope key');
const packageIdentity = {
  v: 2, tenantId: 'tenant-1', scopeId: 'scope-1', epoch: 1, keyId: await scopeKeys.deriveScopeKeyId(scopeKey), recipient: device.id, sender: client.id, recipientKemEpoch: 1,
};
async function forgePackage(identity: any, plaintext: Uint8Array = scopeKey): Promise<any> {
  const { enc, ciphertext } = await hpke.hpkeSealBase({
    recipientPublicKey: provider.sealingPublicKeyBytes(device.kem.publicJwk), info: utf8('byok-sdk.scope-key.v2'), aad: utf8(canonical(identity)), plaintext,
  });
  const unsigned = { ...identity, enc: b64(enc), ciphertext: b64(ciphertext) };
  return { ...unsigned, sig: await signRaw(client, 'byok-scope-key-package-v2\n', unsigned) };
}
const packageCases: any[] = [];
async function packageCase(name: string, value: any) {
  const result = await scopeKeys.openScopeKeyPackage({
    package: value, expected: { tenantId: 'tenant-1', scopeId: 'scope-1', epoch: 1 },
    recipient: { memberId: device.id, kemPublicJwk: device.kem.publicJwk, kemPrivateKey: device.kem.privateKey, kemEpoch: 1 }, senderSigningPublicJwk: client.signing.publicJwk,
  });
  packageCases.push({ name, text: text(value), ...(result.ok ? {} : { failure: result.reason }) });
}
const goodPackage = await forgePackage(packageIdentity);
await packageCase('good', goodPackage);
for (const [name, change] of Object.entries({
  'version 1': { v: 1 }, 'another tenant': { tenantId: 'tenant-2' }, 'another scope': { scopeId: 'scope-2' }, 'another epoch': { epoch: 2 }, 'epoch 0': { epoch: 0 },
  'another recipient': { recipient: stranger.id }, 'another sender': { sender: stranger.id }, 'another KEM epoch': { recipientKemEpoch: 2 }, 'unknown field': { extra: 1 },
  'key id of 21 characters': { keyId: packageIdentity.keyId.slice(1) }, 'id of another key': { keyId: await scopeKeys.deriveScopeKeyId(digest('another')) },
})) await packageCase(name, await forgePackage({ ...packageIdentity, ...change }));
await packageCase('no KEM epoch', await forgePackage(patched(packageIdentity, '/recipientKemEpoch', undefined)));
await packageCase('key of 31 bytes', await forgePackage(packageIdentity, scopeKey.subarray(1)));
await packageCase('unsigned change of the id', { ...goodPackage, keyId: await scopeKeys.deriveScopeKeyId(digest('another')) });
await packageCase('unsigned change of the ciphertext', { ...goodPackage, ciphertext: (await forgePackage(packageIdentity)).ciphertext });
await packageCase('unsigned change of the encapsulated key', { ...goodPackage, enc: (await forgePackage(packageIdentity)).enc });
await packageCase('encapsulated key of 64 bytes', { ...goodPackage, enc: b64(new Uint8Array(64)) });

// ---------------------------------------------------------------------------
// Contents. A case sets one pointer of the base, or seals another plaintext under it.
// ---------------------------------------------------------------------------

const binding = {
  tenantId: 'tenant-1', family: 'task.offer', direction: 'server-to-daemon', identity: { taskId: 'task-1' }, deviceId: 'device-1',
  agentRef: { agentId: 'agent-1', profileRevision: 'revision-1' }, categories: ['task-input', 'agent-message', 'task-output'], notAfter: null as string | null,
};
const template = { ...binding, family: 'routine.template', identity: { routineId: 'routine-1', definitionVersion: 4 }, deviceId: null, notAfter: '2026-12-24T00:00:00.000Z' };
const sealing = { scopeId: 'scope-1', epoch: 2 };

async function forgeContent(content: Uint8Array, under: any = binding) {
  const macInput = concat(utf8(`byok-content-mac-v1\ntask-input\n${under.family}\n${canonical(under.identity)}\n`), content);
  const [salt, nonce] = [digest('byok-rust test salt'), digest(content).subarray(0, 12)];
  const frame = contents.encodeSealedFrame(content);
  const header = {
    v: 1, suite: contents.SEALED_CONTENT_SUITE, category: 'task-input', scope: { id: 'scope-1', epoch: 2, keyId: packageIdentity.keyId }, chainHead: head, sender: client.id,
    salt: b64(salt), nonce: b64(nonce), paddedLength: frame.byteLength, contentMac: `hmac-sha256:${Buffer.from(await hmacSha256(await scopeKeys.deriveSealedMacKey(scopeKey), macInput)).toString('hex')}`,
  };
  const ciphertext = await contents.aesGcm('encrypt', await scopeKeys.deriveSealedContentKey(scopeKey, salt), nonce, contents.sealedContentAad(header, under), frame);
  return { header, ciphertext: b64(ciphertext) };
}
async function open(value: any): Promise<string> {
  const result = await contents.openSealedContent({ ...value, scopeKey, ciphertext: provider.decodeBase64Url(value.ciphertext, 'ciphertext') });
  return result.ok ? 'opened' : result.reason;
}
const contentBase = { binding, sealing, maxContentLength: 65536, ...(await forgeContent(utf8('{"instruction":"do it"}'))) };
const templateBase = { binding: template, sealing, maxContentLength: 65536, ...(await forgeContent(utf8('{"instruction":"do it"}'), template)) };

const zero = (bytes: number) => b64(new Uint8Array(bytes));
const contentCases: any[] = [];
async function contentCase(name: string, pointer: string, to: unknown, base: any = contentBase) {
  contentCases.push({ name, base: base === contentBase ? 'task' : 'template', pointer, ...(to === undefined ? {} : { value: to }), verdict: await open(patched(base, pointer, to)) });
}
for (const [name, pointer, to] of [
  ['higher epoch than sealed', '/header/scope/epoch', 3], ['epoch under the task', '/header/scope/epoch', 1], ['scope', '/header/scope/id', 'scope-2'], ['key id', '/header/scope/keyId', 'A'.repeat(22)],
  ['category', '/header/category', 'task-output'], ['category that the task does not seal', '/header/category', 'memory-projection'],
  ['chain seq', '/header/chainHead/seq', 3], ['chain hash', '/header/chainHead/hash', hash('another')], ['sender', '/header/sender', device.id],
  ['salt', '/header/salt', zero(32)], ['nonce', '/header/nonce', zero(12)], ['padded length', '/header/paddedLength', 512], ['content MAC', '/header/contentMac', `hmac-sha256:${'0'.repeat(64)}`],
  ['truncated', '/ciphertext', contentBase.ciphertext.slice(4)], ['flipped', '/ciphertext', `${contentBase.ciphertext[0] === 'A' ? 'B' : 'A'}${contentBase.ciphertext.slice(1)}`],
  ['content at its limit', '/maxContentLength', 23], ['content over its limit', '/maxContentLength', 22],
  ['task epoch below', '/sealing/epoch', 1], ['task epoch above', '/sealing/epoch', 3], ['task scope', '/sealing/scopeId', 'scope-2'],
  ['tenant', '/binding/tenantId', 'tenant-2'], ['empty tenant', '/binding/tenantId', ''], ['family', '/binding/family', 'task.steer'], ['family of one word', '/binding/family', 'offer'],
  ['family with a line feed', '/binding/family', 'task.offer\n'], ['family in upper case', '/binding/family', 'task.Offer'], ['family with an empty word', '/binding/family', 'task..offer'],
  ['direction', '/binding/direction', 'daemon-to-server'], ['identity', '/binding/identity/taskId', 'task-2'], ['identity as a number', '/binding/identity/taskId', 1], ['more identity', '/binding/identity/steerId', 'steer-1'],
  ['empty identity', '/binding/identity', {}], ['empty identity value', '/binding/identity/taskId', ''], ['identity field with a dash', '/binding/identity', { 'task-id': 'task-1' }],
  ['identity over the safe integers', '/binding/identity/taskId', 2 ** 53], ['device', '/binding/deviceId', 'device-2'], ['empty device', '/binding/deviceId', ''], ['no device', '/binding/deviceId', null],
  ['expiry of a task', '/binding/notAfter', template.notAfter], ['agent', '/binding/agentRef/agentId', 'agent-2'], ['empty agent', '/binding/agentRef/agentId', ''],
  ['profile revision', '/binding/agentRef/profileRevision', 'revision-2'], ['no agent', '/binding/agentRef', null],
  ['fewer categories', '/binding/categories', ['task-input', 'task-output']], ['categories out of order', '/binding/categories', ['agent-message', 'task-input', 'task-output']],
  ['category twice', '/binding/categories', ['task-input', 'task-input', 'agent-message', 'task-output']], ['no categories', '/binding/categories', []],
] as const) await contentCase(name, pointer, to);
await contentCase('template', '/sealing/epoch', 2, templateBase);
await contentCase('expiry', '/binding/notAfter', '2026-12-25T00:00:00.000Z', templateBase);
await contentCase('expiry without milliseconds', '/binding/notAfter', '2026-12-24T00:00:00Z', templateBase);
await contentCase('no expiry', '/binding/notAfter', null, templateBase);
await contentCase('device of a template', '/binding/deviceId', 'device-1', templateBase);
await contentCase('definition version', '/binding/identity/definitionVersion', 5, templateBase);

const nested = (depth: number) => `{"result":${'['.repeat(depth - 1)}${']'.repeat(depth - 1)}}`;
const plaintextCases: any[] = [];
for (const [name, content] of Object.entries<string | Uint8Array>({
  'every kind of value': '{"a":[],"b":{},"c":null,"d":true,"e":-1.5e-7,"f":"\\u0000\\n\\"\\\\/\u007f\u2028\u00e9"}',
  'large number': '{"a":1e+21}', 'integer over 2^53': '{"a":9007199254740992}', 'integer that a double rounds': '{"a":9007199254740993}', 'array index keys': '{"10":1,"9":2}',
  'keys by UTF-16 units': '{"\u{10000}":1,"\uffff":2}', 'keys by code points': '{"\uffff":2,"\u{10000}":1}', 'prototype key': '{"__proto__":1}', '128 levels in a field': nested(129), '140 levels': nested(140),
  'lone surrogate': '{"a":"\\ud800"}',
  'empty object': '{}', array: '[1]', text: '"a"', null: 'null', 'not JSON': '{"a":', 'two values': '{"a":1}{"a":1}', 'keys out of order': '{"b":1,"a":1}', 'key twice': '{"a":1,"a":1}',
  'white space': '{"a": 1}', 'number as 1.0': '{"a":1.0}', 'number as 1e3': '{"a":1e3}', 'number as -0': '{"a":-0}', 'number over the doubles': '{"a":1e400}', 'needless escape': '{"a":"\\u0061"}',
  'escape in upper case': '{"a":"\\u001F"}', 'escaped solidus': '{"a":"\\/"}', 'byte order mark': '\ufeff{"a":1}', 'not UTF-8': Uint8Array.of(0x7b, 0x22, 0xff, 0x22, 0x3a, 0x31, 0x7d),
})) {
  const sealed = await forgeContent(typeof content === 'string' ? utf8(content) : content);
  plaintextCases.push({ name, ...(typeof content === 'string' ? { content } : {}), header: sealed.header, ciphertext: sealed.ciphertext, verdict: await open({ ...contentBase, ...sealed }) });
}

// ---------------------------------------------------------------------------
// Blobs
// ---------------------------------------------------------------------------

const blob = await blobs.sealBlobWithRandomness({
  scopeKey, scope: { id: 'scope-1', epoch: 2 }, chainHead: head, sender: client.id, category: 'task-input', binding, fieldPath: '/instruction/blobRef', bytes: utf8('blob bytes'), maxContentLength: 1024,
}, { salt: digest('byok-rust test blob salt'), nonce: digest('byok-rust test blob nonce').subarray(0, 12) });
const blobBase = { header: contentBase.header, binding, fieldPath: '/instruction/blobRef', params: blob.params, ciphertext: b64(blob.ciphertext), maxContentLength: 1024 };
const blobCases: any[] = [];
for (const [name, pointer, to] of [
  ['good', '/maxContentLength', 10], ['over its limit', '/maxContentLength', 9], ['another path', '/fieldPath', '/instruction/other'], ['path without a slash', '/fieldPath', 'instruction'],
  ['empty path', '/fieldPath', ''], ['path with an empty segment', '/fieldPath', '/a//b'], ['index with a leading zero', '/fieldPath', '/a/01'], ['path with an escape', '/fieldPath', '/a~1b'],
  ['salt', '/params/salt', zero(32)], ['nonce', '/params/nonce', zero(12)], ['padded length', '/params/paddedLength', 512], ['illegal padded length', '/params/paddedLength', 257], ['padded length 0', '/params/paddedLength', 0],
  ['unknown parameter', '/params/extra', 1], ['truncated', '/ciphertext', blobBase.ciphertext.slice(4)], ['the outer ciphertext', '/ciphertext', contentBase.ciphertext],
  ['outer scope', '/header/scope/id', 'scope-2'], ['outer epoch', '/header/scope/epoch', 3], ['outer category', '/header/category', 'task-output'], ['outer chain seq', '/header/chainHead/seq', 3],
  ['outer chain hash', '/header/chainHead/hash', hash('another')], ['outer sender', '/header/sender', device.id], ['tenant', '/binding/tenantId', 'tenant-2'], ['family', '/binding/family', 'task.steer'],
  ['direction', '/binding/direction', 'daemon-to-server'], ['identity', '/binding/identity/taskId', 'task-2'], ['device', '/binding/deviceId', 'device-2'], ['agent', '/binding/agentRef', null],
  ['categories', '/binding/categories', ['task-input', 'task-output']],
] as const) {
  const value = patched(blobBase, pointer, to);
  const result = await blobs.openSealedBlob({ ...value, scopeKey, ciphertext: provider.decodeBase64Url(value.ciphertext, 'ciphertext') });
  blobCases.push({ name, pointer, value: to, verdict: result.ok ? 'opened' : result.reason });
}

// ---------------------------------------------------------------------------
// Provider secrets
// ---------------------------------------------------------------------------

const sealingKey = await keyPair('sealing', 'kem');
const keyId = await provider.deriveSealingKeyId(sealingKey.publicJwk);
const requestHeader = {
  tenantId: 'tenant-1', deviceId: 'device-1', agentId: 'agent-1', requestId: 'request-1', operation: 'configure', operationGeneration: 3,
  expectedProfile: { profileRef: 'profile-1', profileRevision: '7', profileHash: hash('profile') } as any, expectedEnrollmentRevision: 'enrollment-7', expectedPlacementRevision: 'placement:4.2',
  issuedAt: '2026-12-23T00:00:00.000Z', expiresAt: '2026-12-23T00:10:00.000Z',
};
const model = { operation: 'configure', agentId: 'agent-1', providerKind: 'zai', modelId: 'glm-5.3', piModel: { maxTokens: 32000 }, capabilities: ['tools', 'long-context'] };
const paddedSecret = (length: number, secret: Uint8Array, total: number) => {
  const out = new Uint8Array(total);
  out.set([length >> 8, length & 0xff]);
  out.set(secret, 2);
  return out;
};
const secret = utf8('sk-test-\u00e9');

async function forgeRequest(header: any, config: any, options: { padded?: Uint8Array; sealed?: object | null; aad?: object; version?: unknown; extra?: object } = {}): Promise<any> {
  const full = { ...header, configDigest: hash(canonical(config)), ...(header.configDigest === undefined ? {} : { configDigest: header.configDigest }) };
  let sealed: any;
  if (options.sealed !== null) {
    const { enc, ciphertext } = await hpke.hpkeSealBase({
      recipientPublicKey: provider.sealingPublicKeyBytes(sealingKey.publicJwk), info: utf8('byok-sdk.provider-secret.v1'),
      aad: utf8(canonical({ v: 1, ...full, keyId, ...options.aad })), plaintext: options.padded ?? paddedSecret(secret.byteLength, secret, 256),
    });
    sealed = { suite: provider.PROVIDER_SECRET_HPKE_SUITE, keyId, enc: b64(enc), ciphertext: b64(ciphertext), ...options.sealed };
  }
  return { version: options.version ?? 1, header: full, config, ...(sealed === undefined ? {} : { sealed }), ...options.extra };
}
const requestCases: any[] = [];
async function requestCase(name: string, value: any) {
  const entry: any = { name, text: text(value) };
  try {
    const request = provider.parseProviderProvisioningRequest(JSON.parse(entry.text));
    await provider.assertProviderProvisioningConfigDigest(request);
    entry.digest = await provider.providerProvisioningRequestDigest(request);
    if (request.sealed !== undefined) {
      entry.secret = await provider.openProviderProvisioningSecret({ request, recipient: { keyId, publicJwk: sealingKey.publicJwk, privateKey: sealingKey.privateKey } });
    }
  } catch (error: any) {
    if (typeof error.code !== 'string') throw error;
    entry.failure = error.code;
  }
  requestCases.push(entry);
}
const forged = async (name: string, pointer: string, to: unknown) => {
  const { header, config } = patched({ header: requestHeader, config: model }, pointer, to);
  await requestCase(name, await forgeRequest(header, config));
};
const other = (operation: string, config: object) => [{ ...requestHeader, operation }, { operation, agentId: 'agent-1', ...config }] as const;
const { operation: _operation, agentId: _agentId, ...modelFields } = model;

const goodRequest = await forgeRequest(requestHeader, model);
await requestCase('configure', goodRequest);
await requestCase('update_model', await forgeRequest(...other('update_model', modelFields), { sealed: null }));
await requestCase('replace_secret', await forgeRequest(...other('replace_secret', { providerKind: 'zai' })));
await requestCase('delete', await forgeRequest(...other('delete', {}), { sealed: null }));
await requestCase('no expected profile', await forgeRequest({ ...requestHeader, expectedProfile: null }, model));
await requestCase('id of 200 astral characters', await forgeRequest({ ...requestHeader, requestId: '\u{1f600}'.repeat(200) }, model));
await requestCase('id with an inner space and U+0085 at its end', await forgeRequest({ ...requestHeader, requestId: 'a b\u0085' }, model));
await requestCase('secret of the largest length', await forgeRequest(requestHeader, model, { padded: paddedSecret(4094, new Uint8Array(4094).fill(97), 4096) }));
await requestCase('secret with a byte order mark', await forgeRequest(requestHeader, model, { padded: paddedSecret(4, utf8('\ufeffa'), 256) }));

await requestCase('version 2', await forgeRequest(requestHeader, model, { version: 2 }));
await requestCase('unknown field', await forgeRequest(requestHeader, model, { extra: { extra: 1 } }));
await requestCase('no secret for configure', await forgeRequest(requestHeader, model, { sealed: null }));
await requestCase('sealed is null', { ...goodRequest, sealed: null });
await requestCase('a secret for delete', await forgeRequest(...other('delete', {})));
await requestCase('a secret for update_model', await forgeRequest(...other('update_model', modelFields)));
await requestCase('delete with a model', await forgeRequest(...other('delete', { modelId: 'glm-5.3' }), { sealed: null }));
await requestCase('replace_secret with a model', await forgeRequest(...other('replace_secret', { providerKind: 'zai', modelId: 'glm-5.3' })));
await requestCase('unknown operation', await forgeRequest(...other('rename', {}), { sealed: null }));
await requestCase('two operations', await forgeRequest({ ...requestHeader, operation: 'replace_secret' }, model));
await requestCase('two agents', await forgeRequest(requestHeader, { ...model, agentId: 'agent-2' }));
await requestCase('digest of another config', await forgeRequest({ ...requestHeader, configDigest: hash('another') }, model));
for (const field of ['tenantId', 'deviceId', 'requestId']) await forged(`empty ${field}`, `/header/${field}`, '');
await requestCase('empty agentId', await forgeRequest({ ...requestHeader, agentId: '' }, { ...model, agentId: '' }));
for (const [name, pointer, to] of [
  ['id of 201 characters', '/header/requestId', 'a'.repeat(201)], ['id with an outer space', '/header/requestId', 'a '], ['id with U+FEFF at its end', '/header/requestId', 'a\ufeff'],
  ['id with a control character', '/header/requestId', 'a\u0007b'], ['id with DEL', '/header/requestId', 'a\u007fb'], ['unknown header field', '/header/extra', 1],
  ['generation 0', '/header/operationGeneration', 0], ['generation as text', '/header/operationGeneration', '3'],
  ['no member for the profile', '/header/expectedProfile', undefined], ['profile with an unknown field', '/header/expectedProfile/extra', 1],
  ['profile as an array', '/header/expectedProfile', ['profile-1', '7', hash('profile')]], ['profile ref with two separators', '/header/expectedProfile/profileRef', 'a--b'],
  ['profile ref of 65 characters', '/header/expectedProfile/profileRef', 'a'.repeat(65)], ['profile revision with a leading zero', '/header/expectedProfile/profileRevision', '07'],
  ['profile revision of 21 digits', '/header/expectedProfile/profileRevision', '1'.repeat(21)], ['profile hash', '/header/expectedProfile/profileHash', 'sha256:0'],
  ['empty enrollment revision', '/header/expectedEnrollmentRevision', ''], ['enrollment revision with a space', '/header/expectedEnrollmentRevision', 'a b'],
  ['placement revision of 129 characters', '/header/expectedPlacementRevision', 'a'.repeat(129)], ['issued without milliseconds', '/header/issuedAt', '2026-12-23T00:00:00Z'],
  ['expires on a day that does not exist', '/header/expiresAt', '2026-02-30T00:00:00.000Z'], ['unknown config field', '/config/extra', 1],
  ['provider kind in upper case', '/config/providerKind', 'Zai'], ['provider kind of 65 characters', '/config/providerKind', 'a'.repeat(65)], ['empty model', '/config/modelId', ''],
  ['model of 161 characters', '/config/modelId', 'a'.repeat(161)], ['model with an outer space', '/config/modelId', ' a'], ['model with a control character', '/config/modelId', 'a\tb'],
  ['pi model as an array', '/config/piModel', []], ['nine capabilities', '/config/capabilities', [...'abcdefghi']], ['capability twice', '/config/capabilities', ['a', 'a']],
  ['capability with an underscore', '/config/capabilities', ['a_b']], ['empty capability', '/config/capabilities', ['']],
] as const) await forged(name, pointer, to);
await requestCase('generation over the safe integers', patched(goodRequest, '/header/operationGeneration', 2 ** 53));
await requestCase('pi model with a fraction', { ...goodRequest, config: { ...model, piModel: { temperature: 0.5 } } });
await requestCase('another suite', await forgeRequest(requestHeader, model, { sealed: { suite: 'hpke-v2' } }));
await requestCase('key id of 21 characters', await forgeRequest(requestHeader, model, { sealed: { keyId: keyId.slice(1) } }));
await requestCase('unknown field beside the secret', await forgeRequest(requestHeader, model, { sealed: { extra: 1 } }));
await requestCase('encapsulated key of 64 bytes', await forgeRequest(requestHeader, model, { sealed: { enc: zero(64) } }));
await requestCase('ciphertext over its limit', await forgeRequest(requestHeader, model, { sealed: { ciphertext: zero(4113) } }));
await requestCase('sealed to another key', await forgeRequest(requestHeader, model, { sealed: { keyId: 'A'.repeat(22) } }));
for (const [name, padded] of Object.entries({
  'secret of length 0': paddedSecret(0, new Uint8Array(0), 256), 'length over the block': paddedSecret(255, secret, 256), 'a block too many': paddedSecret(secret.byteLength, secret, 512),
  'padding that is not zero': paddedSecret(1, utf8('ab'), 256), 'half a block': paddedSecret(secret.byteLength, secret, 128), 'secret that is not UTF-8': paddedSecret(1, Uint8Array.of(0xff), 256),
})) await requestCase(name, await forgeRequest(requestHeader, model, { padded }));
for (const [field, to] of Object.entries<unknown>({
  tenantId: 'tenant-2', deviceId: 'device-2', requestId: 'request-2', operationGeneration: 4, expectedProfile: null, expectedEnrollmentRevision: 'enrollment-8', expectedPlacementRevision: 'placement-9',
  issuedAt: '2026-12-23T00:00:01.000Z', expiresAt: '2026-12-23T00:15:00.000Z',
})) await requestCase(`tampered ${field}`, patched(goodRequest, `/header/${field}`, to));
await requestCase('tampered agent', { ...goodRequest, header: { ...goodRequest.header, agentId: 'agent-2', configDigest: hash(canonical({ ...model, agentId: 'agent-2' })) }, config: { ...model, agentId: 'agent-2' } });
await requestCase('tampered config with its digest', { ...goodRequest, header: { ...goodRequest.header, configDigest: hash(canonical({ ...model, modelId: 'other' })) }, config: { ...model, modelId: 'other' } });
await requestCase('tampered operation', await forgeRequest(...other('replace_secret', { providerKind: 'zai' }), { aad: { operation: 'configure' } }));
await requestCase('ciphertext of another request', patched(goodRequest, '/sealed/ciphertext', (await forgeRequest(requestHeader, model)).sealed.ciphertext));

const claim = { version: 1, keyId, epoch: 1, publicJwk: sealingKey.publicJwk };
const claimCases = ([
  ['good', claim], ['version 2', { ...claim, version: 2 }], ['epoch 0', { ...claim, epoch: 0 }], ['unknown field', { ...claim, extra: 1 }], ['key id of 21 characters', { ...claim, keyId: keyId.slice(1) }],
  ['private member', { ...claim, publicJwk: sealingKey.jwk }],
] as const).map(([name, value]) => {
  try {
    return { name, text: text(value), canonical: new TextDecoder().decode(provider.sealingKeyClaimCanonicalBytes(value)) };
  } catch {
    return { name, text: text(value) };
  }
});

const cases = {
  records: { client: client.record, device: device.record, stranger: stranger.record }, pv: pv.toString('hex'), scopeKey: scopeKey.toString('hex'), sealingKey: sealingKey.jwk.d,
  bundles: bundleCases, chainStates: Object.fromEntries(Object.entries(states).map(([name, entries]) => [name, entries.map(text)])), chains: chainCases, anchors: anchorCases,
  keyRecords: recordCases, pairingInputs, macs: macCases, packages: packageCases, contentBases: { task: contentBase, template: templateBase }, contents: contentCases, plaintexts: plaintextCases,
  blobBase, blobs: blobCases, requests: requestCases, claims: claimCases,
};
const lines = Object.entries(cases).map(([name, value]) => {
  if (!Array.isArray(value)) return `${text(name)}:${text(value)}`;
  return `${text(name)}:[\n${value.map(text).join(',\n')}\n]`;
});
writeFileSync(new URL('sealed-cases-v1.json', import.meta.url), `{${lines.join(',\n')}}\n`);
for (const [name, value] of Object.entries(cases)) if (Array.isArray(value)) console.log(name, value.length);
