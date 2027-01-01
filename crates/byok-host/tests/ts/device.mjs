// The device of the staged `@byok-sdk/device` with an agent that answers at once. All its state
// is below one folder, its credential is a file there, and it may start no process but the scripts of
// its own package: so it reaches neither a keychain nor the CLI of a real agent.
import { createRequire, syncBuiltinESMExports } from 'node:module';
import { readFileSync, realpathSync } from 'node:fs';
import { writeFile } from 'node:fs/promises';
import { extname, join } from 'node:path';
import { createInterface } from 'node:readline';
import { setTimeout as pause } from 'node:timers/promises';

const ownScripts = realpathSync(join(import.meta.dirname, 'node_modules', '@byok-sdk', 'cli', 'dist')) + '/';
const processes = createRequire(import.meta.url)('node:child_process');
for (const name of ['spawn', 'spawnSync', 'exec', 'execSync', 'execFile', 'execFileSync', 'fork']) {
  const start = processes[name];
  processes[name] = (file, args, ...rest) => {
    if (name === 'spawn' && file === process.execPath && args[0]?.startsWith(ownScripts)) return start(file, args, ...rest);
    throw new Error(`the test device must not start ${file}`);
  };
}
syncBuiltinESMExports();

const { createDaemonWithAdapters, driverAdapterFromBrain } = await import('@byok-sdk/device/internal');
const { fakeBrain, setLoginShellSnapshotSource } = await import('@byok-sdk/worker/testing');
const { BYOK_SERVER: serverUrl, BYOK_CODE: code, BYOK_STATE: state } = process.env;

const snapshot = { status: { source: 'login-shell', shell: 'test', durationMs: 0 }, env: {} };
setLoginShellSnapshotSource(async () => snapshot);

const say = (line) => process.stdout.write(`${JSON.stringify(line)}\n`);

const step = () => pause(400);

/** What an agent finds when it opens the images. */
const seen = (images = []) => images.map(({ path }) => ` ${readFileSync(path, 'utf8')}${extname(path)}.`).join('');

/** Gives the documents to `submit_result`, and tells which of them it took. */
async function submit({ command, args }, documents) {
  const server = processes.spawn(command, args, { stdio: ['pipe', 'pipe', 'inherit'] });
  const lines = createInterface({ input: server.stdout })[Symbol.asyncIterator]();
  const send = (message) => server.stdin.write(`${JSON.stringify({ jsonrpc: '2.0', ...message })}\n`);
  const ask = async (id, method, params) => {
    send({ id, method, params });
    for (;;) {
      const answer = JSON.parse((await lines.next()).value);
      if (answer.id === id) return answer.result;
    }
  };
  const clientInfo = { name: 'test', version: '1' };
  await ask(0, 'initialize', { protocolVersion: '2025-06-18', capabilities: {}, clientInfo });
  send({ method: 'notifications/initialized' });
  const taken = [];
  for (const [index, document] of documents.entries()) {
    const { isError } = await ask(index + 1, 'tools/call', { name: 'submit_result', arguments: document });
    taken.push(isError !== true);
  }
  server.kill();
  return taken;
}

/** What the agent of `byok-worker/tests/cloud/agent.rs` does for an instruction with a word in brackets. */
async function* play(instruction, words, servers, images) {
  if (instruction.includes('[submit]')) {
    const [server] = Object.values(servers);
    const taken = await submit(server, [{ answer: 1 }, { answer: 'yes' }]);
    yield { type: 'progress', text: `Taken: ${taken.join(', ')}` };
    await step();
  } else if (instruction.includes('[wait]')) {
    yield { type: 'progress', text: `Working.${seen(images)}` };
    const steered = await words;
    if (steered === undefined) return;
    yield { type: 'progress', text: `Steered: ${steered}` };
    await step();
  } else if (instruction.includes('[tool]') || instruction.includes('[long]')) {
    const [, own] = instruction.split('[long]');
    const output = own === undefined ? 'Say hello.' : '0123456789'.repeat(20_000) + own;
    yield { type: 'tool_use', tool: 'echo', input: { say: 'hello' }, toolCallId: 'call-1' };
    await step();
    yield { type: 'tool_result', tool: 'echo', output, toolCallId: 'call-1', isError: false };
    await step();
    yield { type: 'usage', inputTokens: 7, outputTokens: 5 };
    await step();
    yield { type: 'progress', text: 'Done.' };
    await step();
  } else {
    const [, own = ''] = instruction.split('[count]');
    yield { type: 'progress', text: `Hello after ${own.split('#').length - 1} marks.` };
    await step();
  }
  yield { type: 'turn_end' };
}

/** Everything that `byok-host/tests/ts_device.rs` looks for. */
async function* show(instruction, cwd) {
  // Only the task with the long instruction is watched, and the others end soon.
  const watched = instruction.length > 10_000;
  const next = () => (watched ? step() : undefined);
  yield { type: 'progress', text: 'Hello from the fake agent.' };
  // Of all events within 250 ms, the client sends only the last one.
  await next();
  // The client puts its own text before the instruction, and moves a long result into a blob.
  const output = instruction.slice(instruction.indexOf('Say hello.'));
  yield { type: 'tool_use', tool: 'echo', input: { say: 'hello' } };
  await next();
  yield { type: 'tool_result', tool: 'echo', output };
  await next();
  yield { type: 'usage', inputTokens: 7, outputTokens: 5 };
  await next();
  // The client sends a small file in the message, and a larger one as a blob.
  for (const [name, size] of watched ? [['small.txt', 10], ['large.txt', 100_000]] : []) {
    await writeFile(join(cwd, name), 'a'.repeat(size));
    yield { type: 'artifact', name, contentType: 'text/plain' };
  }
  yield { type: 'turn_end' };
}

const agent = { ...driverAdapterFromBrain(fakeBrain('pi')),
  prepare: async () => ({
    kind: 'prepared',
    operation: {
      start: async ({ instruction, manifest, mcpServers, images }) => {
        let tell;
        const words = new Promise((resolve) => {
          tell = resolve;
        });
        const cwd = manifest.cwd ?? manifest.workspace.workspaceDir;
        const isPlay = /\[(wait|tool|long|count|submit)\]/u.test(instruction);
        return {
          sessionRef: 'session-1',
          events: isPlay ? play(instruction, words, mcpServers ?? manifest.mcpServers, images) : show(instruction, cwd),
          capabilities: { images: true },
          steer: async (text, options) => tell(text + seen(options?.images)),
          followUp: async () => {},
          interrupt: async () => tell(),
          close: async () => tell(),
          evidence: () => ({ decodeDropped: 0, unmappedFrames: 0, syntheticToolResults: 0 }),
        };
      },
    },
  }),
};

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
