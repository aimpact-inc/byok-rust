// A Host on the published TypeScript SDK, for `tests/identity/ts.rs`. It reads commands from
// standard input and ends with it.
import { serve } from '@hono/node-server';
import { createByokServer } from '@byok-sdk/server';
import { createInterface } from 'node:readline';

const productId = 'product';
const server = createByokServer({ productId });
const url = await new Promise((resolve) => {
  serve({ fetch: server.hono.fetch, hostname: '127.0.0.1', port: 0 }, ({ port }) =>
    resolve(`http://127.0.0.1:${port}`),
  );
});

const commands = {
  url: () => url,
  code: async () => (await server.pairing.createPairingCode({ productId })).code,
  devices: async () => (await server.machines.list()).map((machine) => machine.deviceId),
  revoke: async (deviceId) => {
    await server.devices.revoke(deviceId);
    return true;
  },
};

for await (const line of createInterface({ input: process.stdin })) {
  const [command, argument] = line.split(' ');
  console.log(JSON.stringify(await commands[command](argument)));
}
process.exit(0);
