// The Host that a hosted product runs: the published `@byok-sdk/cloud` over a real Postgres, with an
// object store whose addresses are signed as those of S3 and R2. Everything listens on this machine
// only and lives in one folder. It reads one JSON array `[command, ...arguments]` per line from
// standard input, answers each with a line of JSON, and ends with the input.
import { serve } from '@hono/node-server';
import {
  createByokCloud, createHmacTokenSigner, createInProcessMailboxWake, createWebCrypto,
  fullCapabilityDeclaration, tenantId,
} from '@byok-sdk/cloud';
import {
  createByokPool, createPostgresCloudStores, createPostgresCoreStores, migrate, migrationsDir,
  PostgresProofReceiptRetentionAuthority,
} from '@byok-sdk/cloud-dataplane';
import { AwsV4Signer } from 'aws4fetch';
import { execFileSync, spawn } from 'node:child_process';
import { createHash, randomUUID } from 'node:crypto';
import { mkdtempSync, realpathSync, rmSync } from 'node:fs';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createInterface } from 'node:readline';
import { setTimeout as pause } from 'node:timers/promises';

const productId = 'product';
const tenant = tenantId('tenant');
const place = realpathSync(mkdtempSync(join(tmpdir(), 'byok-cloud-')));
const freePort = () => new Promise((resolve) => {
  const probe = createServer().listen(0, '127.0.0.1', () => {
    const { port } = probe.address();
    probe.close(() => resolve(port));
  });
});

// --- Postgres ---

const env = { PATH: process.env.PATH, LC_ALL: 'C' };
const data = join(place, 'data');
execFileSync('initdb', ['-D', data, '-U', 'byok', '--auth=trust', '-E', 'UTF8'], { env, stdio: 'ignore' });
const databasePort = await freePort();
const database = spawn(
  'postgres',
  ['-D', data, '-h', '127.0.0.1', '-p', databasePort, '-k', '', '-c', 'fsync=off'],
  { env, stdio: 'ignore' },
);
const pool = createByokPool({ connectionString: `postgres://byok@127.0.0.1:${databasePort}/postgres`, max: 8 });
for (let tries = 1; ; tries += 1) {
  try {
    await pool.query('SELECT 1');
    break;
  } catch (error) {
    if (tries === 100) throw error;
    await pause(100);
  }
}
await migrate(pool, migrationsDir());

// --- The object store ---

const port = await freePort();
const origin = `http://127.0.0.1:${port}`;
const credentials = { accessKeyId: 'key', secretAccessKey: 'secret', region: 'auto', service: 's3' };
const objects = new Map();

/** Whether the address allows exactly this request, with the headers that it was signed for. */
async function isSigned(request) {
  const url = new URL(request.url);
  const taken = (name) => {
    const value = url.searchParams.get(name);
    url.searchParams.delete(name);
    return value;
  };
  const signature = taken('X-Amz-Signature');
  const datetime = taken('X-Amz-Date');
  const names = (taken('X-Amz-SignedHeaders') ?? '').split(';').filter((name) => name !== 'host');
  taken('X-Amz-Algorithm');
  taken('X-Amz-Credential');
  if (!signature || !datetime) return false;
  const headers = Object.fromEntries(names.map((name) => [name, request.headers.get(name) ?? '']));
  const signer = new AwsV4Signer({
    ...credentials, method: request.method, url, headers, datetime, signQuery: true, allHeaders: true,
  });
  return (await signer.sign()).url.searchParams.get('X-Amz-Signature') === signature;
}

async function store(request) {
  const { pathname: key } = new URL(request.url);
  // The SDK signs its own requests with a header. No device may.
  const isHost = request.headers.has('x-amz-date');
  if (!isHost && request.headers.has('authorization')) return new Response('two credentials', { status: 400 });
  if (!isHost && !(await isSigned(request))) return new Response('SignatureDoesNotMatch', { status: 403 });
  if (request.method === 'PUT') {
    const bytes = Buffer.from(await request.arrayBuffer());
    objects.set(key, { bytes, type: request.headers.get('content-type') });
    return new Response(null, { status: 200 });
  }
  const object = objects.get(key);
  if (!object) return new Response('NoSuchKey', { status: 404 });
  const headers = { 'content-type': object.type, 'content-length': String(object.bytes.length) };
  return new Response(request.method === 'HEAD' ? null : object.bytes, { headers });
}

// --- The cloud ---

const clock = { now: () => new Date() };
const crypto = createWebCrypto();
const objectStorage = {
  endpoint: origin, bucket: 'objects', signingClock: clock, region: credentials.region,
  accessKeyId: credentials.accessKeyId, secretAccessKey: credentials.secretAccessKey,
};
const core = createPostgresCoreStores({ pool, clock, objectStorage });
const rateLimit = { tokensPerSecond: 1_000, burst: 1_000 };
const stores = await createPostgresCloudStores({ pool, clock, crypto, objectStorage, rateLimit });
const declared = fullCapabilityDeclaration();
const cloud = createByokCloud({
  core,
  cloud: stores,
  clock,
  crypto,
  mailboxWake: createInProcessMailboxWake(),
  proofReceiptRetention: { authority: new PostgresProofReceiptRetentionAuthority(pool) },
  tokenSigner: createHmacTokenSigner(new Uint8Array(32).fill(3), clock),
  // A device renews its access more than once in a test.
  accessTokenTtlSeconds: 5,
  capabilities: {
    ...declared,
    capabilities: declared.capabilities.filter((capability) => capability !== 'blobs.contentproxy'),
  },
});
await core.quota.writeEntitlement(tenant, {
  version: 1n, hardLimitBytes: 1_000_000_000n, maxObjectBytes: 100_000_000n, maxInlineBytes: 1_000_000n,
  mailboxLimitBytes: 100_000_000n, retentionPolicyId: 'test',
});

/** Every message of a device with its answer, and every request that carried none. */
const heard = [];
/** Requests with a message of one of these types get lost on their way. */
let lost = [];

async function answer(request) {
  const { pathname } = new URL(request.url);
  if (pathname.startsWith('/objects/')) {
    const response = await store(request);
    heard.push({ request: `${request.method} object ${response.status}` });
    return response;
  }
  const body = request.method === 'POST' ? await request.clone().text() : '';
  const messages = pathname === '/byok/messages' ? JSON.parse(body).messages : [];
  if (messages.some(({ type }) => lost.includes(type))) {
    heard.push(...messages.map(({ type, task_id: task }) => ({ lost: type, task })));
    return new Response(null, { status: 503 });
  }
  const response = await cloud.fetch(request);
  if (messages.length === 0) {
    const path = pathname.replace(/sha256[^/]*/u, '<blob>');
    heard.push({ request: `${request.method} ${path} ${response.status}` });
  } else {
    const outcomes = response.ok ? (await response.clone().json()).outcomes : [];
    heard.push(...messages.map(({ id, type, task_id: task, payload }) => {
      const outcome = outcomes.find((outcome) => outcome.id === id);
      return { type, task, payload, outcome: outcome?.outcome ?? response.status, reason: outcome?.reason };
    }));
  }
  return response;
}

let http;
const listen = () => new Promise((resolve) => {
  http = serve({ fetch: answer, hostname: '127.0.0.1', port }, resolve);
});
await listen();

/** What a product does before it submits a task that names the content. */
async function put(text) {
  const bytes = Buffer.from(text);
  const contentHash = `sha256:${createHash('sha256').update(bytes).digest('hex')}`;
  const contentType = 'text/plain; charset=utf-8';
  const reservationId = randomUUID();
  const reservation = await core.quota.reserve(tenant, {
    reservationId, kind: 'object', expectedBytes: BigInt(bytes.length), contentHash, contentType, ttlMs: 60_000,
  });
  const { blobId, uploadUrl } = await stores.blobs.createUpload(tenant, reservation);
  const headers = { 'content-type': contentType };
  const uploaded = await fetch(uploadUrl, { method: 'PUT', headers, body: bytes });
  if (!uploaded.ok) throw new Error(`the upload got ${uploaded.status}`);
  const observed = await stores.blobs.observeUpload(tenant, blobId, reservation);
  await core.quota.finalizeReservation(tenant, { reservationId, ...observed });
  return { blobId, size: bytes.length, contentType, contentHash };
}

const commands = {
  url: () => origin,
  code: async () => (await cloud.createPairingCode(tenant, { productId })).code,
  devices: async () => (await cloud.listDevices(tenant)).map(({ deviceId }) => deviceId),
  /** What the device said of itself. */
  device: async (id) => {
    const device = (await cloud.listDevices(tenant)).find(({ deviceId }) => deviceId === id);
    return { capabilities: device?.capabilities ?? null, harnesses: device?.harnesses ?? null };
  },
  revoke: (deviceId) => cloud.revokeDevice(tenant, deviceId),
  put,
  submit: async (deviceId, taskId, instruction) => {
    const transfers = { workspace: 'disabled', transcript: 'disabled', artifact: 'disabled' };
    await cloud.submitAgentExecution(tenant, {
      taskId,
      deviceId,
      payload: {
        instruction,
        agentRef: { agentId: 'agent', profileRevision: '1' },
        session: { mode: 'fresh' },
        target: { lane: 'harness', harnessId: 'pi', selection: { mode: 'device-default' } },
        egressPolicy: {
          policyRevision: 'default-v1',
          activity: { delivery: 'latest-value', maxCoalesceMs: 250, maxEventBytes: 262144 },
          reliable: {
            maxPendingEventsPerAgent: 256, maxPendingBytesPerAgent: 4194304, maxPendingBytesPerTenant: 16777216,
          },
          transfers,
        },
        terminalProjection: { mode: 'none' },
      },
    });
  },
  cancel: (taskId) => cloud.cancelTask(tenant, taskId, 'user'),
  steer: (taskId, text) => cloud.steerTask(tenant, taskId, { text }),
  heard: () => heard,
  lose: (...types) => {
    lost = types;
  },
  offline: () => new Promise((resolve) => {
    http.close(() => resolve());
    http.closeAllConnections();
  }),
  online: listen,
  /** What the product reads of a task. */
  task: async (taskId) => {
    const attempt = await cloud.readTaskAttempt(tenant, taskId);
    const activity = await cloud.readActivity(tenant, taskId);
    const result = await cloud.readTaskResult(tenant, taskId);
    return { attempt: attempt ?? null, activity: activity ?? null, result: result ?? null };
  },
  /** The digest of the bytes that the store holds under this id, when they are committed. */
  content: async (blobId) => {
    const url = await stores.blobs.getDownloadUrl(tenant, blobId);
    if (!url) return null;
    const bytes = Buffer.from(await (await fetch(url)).arrayBuffer());
    return { size: bytes.length, contentHash: `sha256:${createHash('sha256').update(bytes).digest('hex')}` };
  },
};

const plain = (_, value) => (typeof value === 'bigint' ? Number(value) : value);
for await (const line of createInterface({ input: process.stdin })) {
  const [command, ...rest] = JSON.parse(line);
  let reply;
  try {
    reply = { ok: (await commands[command](...rest)) ?? null };
  } catch (error) {
    reply = { error: `${command}: ${error.stack}` };
  }
  console.log(JSON.stringify(reply, plain));
}
await pool.end().catch(() => {});
database.kill('SIGINT');
await new Promise((resolve) => database.once('exit', resolve));
rmSync(place, { recursive: true });
process.exit(0);
