// A Host on the published TypeScript SDK, for `tests/identity/ts.rs`. It reads commands from
// standard input and ends with it.
import { serve } from '@hono/node-server';
import { createByokServer } from '@byok-sdk/server';
import { createHash } from 'node:crypto';
import { createInterface } from 'node:readline';

const productId = 'product';
const server = createByokServer({ productId });
const url = await new Promise((resolve) => {
  serve({ fetch: server.hono.fetch, hostname: '127.0.0.1', port: 0 }, ({ port }) =>
    resolve(`http://127.0.0.1:${port}`),
  );
});

const agentRef = { agentId: 'agent', profileRevision: '1' };
const projectionId = '00000000-0000-4000-8000-000000000001';

const commands = {
  url: () => url,
  code: async () => (await server.pairing.createPairingCode({ productId })).code,
  devices: async () => (await server.machines.list()).map((machine) => machine.deviceId),
  harnesses: async () =>
    (await server.machines.list()).flatMap((machine) => (machine.harnesses ?? []).map(({ id }) => id)),
  revoke: async (deviceId) => {
    await server.devices.revoke(deviceId);
    return true;
  },
  // The instructions of the agent, and their hash.
  project: async (deviceId) => {
    const projection = { persona: 'Be brief.', schemaVersion: 'bot-profile.v1' };
    const digest = createHash('sha256').update(JSON.stringify(projection)).digest('hex');
    const projectionHash = `sha256:${digest}`;
    const payload = { requestId: projectionId, agentRef, projectionHash, projection };
    await server.enqueueAgentHomeProjection({ deviceId, payload });
    return projectionHash;
  },
  projected: async (deviceId) =>
    (await server.readAgentHomeProjection(deviceId, agentRef, projectionId)).status,
  // A task for the device, with the id `task-1`.
  submit: async (deviceId) => {
    await server.executions.submit({
      taskId: 'task-1',
      deviceId,
      payload: {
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
    });
    return true;
  },
  // The last message of the device about the task, and what the Host shows of its progress.
  ended: async () => {
    const terminal = await server.tasks.deviceTerminal('task-1');
    const timeline = await server.tasks.timeline('task-1');
    return [terminal?.envelope ?? null, timeline?.items ?? null];
  },
};

for await (const line of createInterface({ input: process.stdin })) {
  const [command, argument] = line.split(' ');
  console.log(JSON.stringify(await commands[command](argument)));
}
process.exit(0);
