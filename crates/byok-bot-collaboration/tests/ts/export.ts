// Writes down the calls that the tests of the TypeScript SDK make to its Bot collaboration rules.
//
//   bun export.ts <byok-sdk checkout>
//
// The checkout is only read. The script unpacks the pinned commit into a temporary folder, takes
// the installed third-party packages from the checkout, runs the test files unchanged with
// record.ts in front of them and replaces rule-cases.ndjson.
import { spawnSync } from 'node:child_process';
import { copyFileSync, mkdtempSync, mkdirSync, readdirSync, readFileSync, realpathSync, rmSync, symlinkSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';

const COMMIT = 'fdd4c9408b564af30d7a8f8a6a8c76541d118c67';
const files = (...names: string[]) => names.map(name => `src/${name}.test.ts`);
const TESTS = files('rules/autonomy', 'rules/coalesce', 'rules/commands', 'rules/outcome', 'rules/priority', 'rules/sync', 'rules/threads',
  'rules/terminal-facts', 'thread-lifecycle-contract', 'coalesce', 'without-host');
// These test the store too. Only their cards and questions are cases of a rule.
const ASKS = files('rules/questions', 'commit-contract', 'card-call-contract');
// The random walk states no single results. The other tests start a Host, which record.ts refuses. without-host.test.ts
// makes their calls.
const SKIPPED = ['under random interleaving', 'validates the policy at construction', 'freezes the same intent key and instruction',
  'blocks one input over the ContextPack budget'];
const NAMES = `^(?!.*(${SKIPPED.join('|')}))`;

const checkout = resolve(process.argv[2] ?? '');
const here = import.meta.dir;
const root = realpathSync(mkdtempSync(join(tmpdir(), 'bot-rules-')));
const run = (command: string, args: string[], cwd: string, env = {}) => {
  const result = spawnSync(command, args, { cwd, env: { ...process.env, ...env }, maxBuffer: 1 << 30 });
  if (result.status !== 0) throw new Error(`${command} failed: ${result.stderr}${result.stdout}`);
  return result.stdout;
};
try {
  const tar = join(root, 'source.tar');
  run('git', ['-C', checkout, 'archive', '-o', tar, COMMIT, 'packages'], root);
  run('tar', ['xf', tar], root);
  const scope = join(root, 'node_modules/@byok-sdk');
  mkdirSync(scope, { recursive: true });
  for (const name of readdirSync(join(root, 'packages'))) {
    const folder = join(root, 'packages', name), manifest = join(folder, 'package.json');
    let text: string;
    try { text = readFileSync(manifest, 'utf8'); } catch { continue; }
    // The packages import each other from source, so nothing of another commit's build is used.
    writeFileSync(manifest, text.replace(/"\.\/dist\/([^"]+?)\.js"/g, '"./src/$1.ts"'));
    symlinkSync(folder, join(scope, name));
    const installed = join(checkout, 'packages', name, 'node_modules');
    let packages: string[] = [];
    try { packages = readdirSync(installed); } catch { continue; }
    mkdirSync(join(folder, 'node_modules'), { recursive: true });
    for (const entry of packages) {
      if (entry !== '@byok-sdk' && !entry.startsWith('.')) symlinkSync(join(installed, entry), join(folder, 'node_modules', entry));
    }
  }
  copyFileSync(join(here, 'without-host.test.ts'), join(root, 'packages/bot-collaboration/src/without-host.test.ts'));
  const out = join(root, 'calls.ndjson');
  writeFileSync(out, '');
  for (const [tests, env] of [[TESTS, {}], [ASKS, { ONLY_ASKS: '1' }]] as const) {
    const log = spawnSync('bun', ['test', '--preload', join(here, 'record.ts'), '--test-name-pattern', NAMES, ...tests],
      { cwd: join(root, 'packages/bot-collaboration'), env: { ...process.env, ...env, CALLS: out }, maxBuffer: 1 << 30 });
    process.stderr.write(log.stderr);
    if (log.status !== 0) throw new Error('A test of the TypeScript SDK failed');
  }
  const cases = [...new Set(readFileSync(out, 'utf8').trimEnd().split('\n'))].sort();
  writeFileSync(join(here, 'rule-cases.ndjson'), cases.join('\n') + '\n');
  console.log(`${cases.length} cases`);
} finally {
  rmSync(root, { recursive: true, force: true });
}
