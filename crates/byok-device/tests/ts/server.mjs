// A Host on the staged TypeScript SDK, for `tests/identity/ts.rs`. It reads commands from
// standard input and ends with it.
import { serve } from '@hono/node-server';
import { openEmbeddedHost } from '@byok-sdk/host/node';
import { join } from 'node:path';
import { createHash } from 'node:crypto';
import { createInterface } from 'node:readline';

const productId = 'product';
let projectionReceipt;
const progress = [];
const server = await openEmbeddedHost({
  productId, path: join(import.meta.dirname, `host-${process.pid}.sqlite`), keepMs: 8n * 86400000n,
  observer: {
    onInboundCommitted({ envelope }) { if (envelope.type === 'task.progress') progress.push(envelope.payload); },
    onAgentHomeProjectionCompleted(receipt) { projectionReceipt = receipt; },
  },
});
const { tenant, app, runs } = server;
const url = await new Promise((resolve) => {
  serve({ fetch: server.fetch, hostname: '127.0.0.1', port: 0 }, ({ port }) =>
    resolve(`http://127.0.0.1:${port}`),
  );
});

const agentRef = { agentId: 'agent', profileRevision: '1' };

const commands = {
  url: () => url,
  code: async () => (await server.createPairingCode()).code,
  devices: async () => (await app.listMachines(tenant)).map((machine) => machine.deviceId),
  harnesses: async () =>
    (await app.listMachines(tenant)).flatMap((machine) => (machine.harnesses ?? []).map(({ id }) => id)),
  revoke: async (deviceId) => {
    await app.revokeDevice(tenant, deviceId);
    return true;
  },
  // The instructions of the agent, and their hash.
  project: async (deviceId) => {
    const projection = { persona: 'Be brief.', schemaVersion: 'bot-profile.v1' };
    const digest = createHash('sha256').update(JSON.stringify(projection)).digest('hex');
    const projectionHash = `sha256:${digest}`;
    await runs.giveHome(tenant, deviceId, agentRef.agentId, projection.persona, 1n);
    return projectionHash;
  },
  projected: async () => projectionReceipt?.status ?? 'waiting',
  submit: async (deviceId) => {
    await runs.submit(tenant, {
      run: 'task', installation: deviceId, home: {access:'writer'}, wait:86400000n,
      retry: { delays: [], failures:false },
      offer: {
        instruction: 'hello',
        agentRef,
        session: { mode: 'fresh' },
        target: { lane: 'harness', harnessId: 'pi', selection: { mode: 'device-default' } },
        egressPolicy: {
          policyRevision: 'default-v1',
          activity: { delivery: 'latest-value', maxCoalesceMs: 250, maxEventBytes: 262144 },
          reliable: {
            maxPendingEventsPerAgent: 256,
            maxPendingBytesPerAgent: 4194304,
            maxPendingBytesPerTenant: 16777216,
          },
          transfers: { workspace: 'disabled', transcript: 'disabled', artifact: 'disabled' },
        },
        terminalProjection: { mode: 'none' },
      },
    }, BigInt(Date.now()));
    return true;
  },
  // The last message of the device about the task, and what the Host shows of its progress.
  ended: async () => {
    const terminal = await runs.terminal(tenant,'task.1');
    return [terminal?.envelope ?? null, progress];
  },
};

for await (const line of createInterface({ input: process.stdin })) {
  const [command, argument] = line.split(' ');
  console.log(JSON.stringify(await commands[command](argument)));
}
await server.close();
process.exit(0);
