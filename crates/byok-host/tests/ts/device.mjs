// The device of the published `@byok-sdk/client` with an agent that answers at once. All its state
// is below one folder, its credential is a file there, and it may start no process: so it reaches
// neither a keychain nor the CLI of a real agent.
import { createRequire, syncBuiltinESMExports } from 'node:module';
import { writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { setTimeout as pause } from 'node:timers/promises';

const processes = createRequire(import.meta.url)('node:child_process');
for (const name of ['spawn', 'spawnSync', 'exec', 'execSync', 'execFile', 'execFileSync', 'fork']) {
  processes[name] = (file) => {
    throw new Error(`the test device must not start ${file}`);
  };
}
syncBuiltinESMExports();

const { createDaemonWithAdapters } = await import('@byok-sdk/client');
const { fakeRuntimeAdapter, setLoginShellSnapshotSource } = await import('@byok-sdk/client/testing');
const { BYOK_SERVER: serverUrl, BYOK_CODE: code, BYOK_STATE: state } = process.env;

const snapshot = { status: { source: 'login-shell', shell: 'test', durationMs: 0 }, env: {} };
setLoginShellSnapshotSource(async () => snapshot);

const say = (line) => process.stdout.write(`${JSON.stringify(line)}\n`);

const agent = fakeRuntimeAdapter('pi', {
  prepare: async () => ({
    kind: 'prepared',
    operation: {
      start: async ({ instruction, manifest }) => ({
        sessionRef: 'session-1',
        events: (async function* () {
          // Only the task with the long instruction is watched, and the others end soon.
          const watched = instruction.length > 10_000;
          const step = () => pause(watched ? 400 : 0);
          yield { type: 'progress', text: 'Hello from the fake agent.' };
          // Of all events within 250 ms, the client sends only the last one.
          await step();
          // The client puts its own text before the instruction, and moves a long result into a blob.
          const output = instruction.slice(instruction.indexOf('Say hello.'));
          yield { type: 'tool_use', tool: 'echo', input: { say: 'hello' } };
          await step();
          yield { type: 'tool_result', tool: 'echo', output };
          await step();
          yield { type: 'usage', inputTokens: 7, outputTokens: 5 };
          await step();
          // The client sends a small file in the message, and a larger one as a blob.
          for (const [name, size] of watched ? [['small.txt', 10], ['large.txt', 100_000]] : []) {
            await writeFile(join(manifest.cwd ?? manifest.workspace.workspaceDir, name), 'a'.repeat(size));
            yield { type: 'artifact', name, contentType: 'text/plain' };
          }
          yield { type: 'turn_end' };
        })(),
        steer: async () => {},
        followUp: async () => {},
        interrupt: async () => {},
        close: async () => {},
        evidence: () => ({ decodeDropped: 0, unmappedFrames: 0, syntheticToolResults: 0 }),
      }),
    },
  }),
});

const transfers = { workspace: 'disabled', transcript: 'disabled', artifact: 'disabled' };
const device = createDaemonWithAdapters(
  {
    productId: 'product',
    productName: 'Product',
    localAgentRelease: { version: '0.0.0-test' },
    serverUrl,
    storeDir: join(state, 'store'),
    storage: { scratchRoot: join(state, 'scratch') },
    agentHome: { hostStorageRoot: join(state, 'home') },
    deviceCredentials: { filePath: join(state, 'credentials.json') },
    machineId: async () => undefined,
    agentEgress: {
      policy: {
        policyRevision: 'default-v1',
        activity: { delivery: 'latest-value', maxCoalesceMs: 250, maxEventBytes: 262144 },
        reliable: {
          maxPendingEventsPerAgent: 256,
          maxPendingBytesPerAgent: 4194304,
          maxPendingBytesPerTenant: 16777216,
        },
        transfers,
      },
    },
  },
  [agent],
  { longPoll: { retryDelayMs: 50, idleDelayMs: 10 } },
);
device.subscribe((event) => {
  say(event);
  if (event.kind === 'lifecycle' && event.lifecycle?.phase === 'halted') process.exit(0);
});
if (code) {
  const { deviceId } = await device.pair(code);
  say({ kind: 'paired', deviceId });
}
await device.start();
