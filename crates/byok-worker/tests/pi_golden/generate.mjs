// Runs the cases below through the tools of the TypeScript version of Pi, with Bun or Node:
//
//   bun generate.mjs <node_modules/@earendil-works of an installation>
//
// It writes `cases.json`, which the tests compare with, and `src/tools/definitions.json`, which the
// worker sends to the model as it is. Each case runs in a process of its own, whose home directory
// is a new temporary one.

import { execFileSync } from 'node:child_process';
import { mkdirSync, mkdtempSync, readFileSync, realpathSync, rmSync, writeFileSync } from 'node:fs';
import { homedir, tmpdir } from 'node:os';
import path from 'node:path';

const installed = realpathSync(path.resolve(process.argv[2], 'pi-coding-agent'));
const load = file => import(path.join(installed, 'dist/core/tools', file));

const many = (line, times) => ({ repeat: line, times });
const hex = text => ({ hex: text });
const one = (oldText, newText) => ({ path: 'a', edits: [{ oldText, newText }] });
const PNG = Buffer.from('iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNk+M9QDwADhgGAWjR9awAAAABJRU5ErkJggg==', 'base64');
/** 24 bits for each pixel, all of one color. */
function bmp(width, height) {
  const more = Math.ceil(width * 3 / 4) * 4 * height;
  const header = Buffer.alloc(54);
  header.write('BM');
  header.writeUInt32LE(54 + more, 2);
  header.writeUInt32LE(54, 10);
  header.writeUInt32LE(40, 14);
  header.writeInt32LE(width, 18);
  header.writeInt32LE(height, 22);
  header.writeUInt16LE(1, 26);
  header.writeUInt16LE(24, 28);
  return { hex: header.toString('hex'), zeros: more };
}

// [tool, arguments, files, only on]. A path is below the stage, which is the home
// directory of the case. `work` is the working directory.
const cases = [
  ['read', { path: 'a' }, { 'work/a': 'one\ntwo\n' }],
  ['read', { path: 'a' }, { 'work/a': '' }],
  ['read', { path: 'a' }, { 'work/a': 'no end' }],
  ['read', { path: 'a' }, { 'work/a': '\ufeffone\r\ntwo\r\n' }],
  ['read', { path: 'a' }, { 'work/a': hex('61ff62e4b8000a63e4b8') }],
  ['read', { path: 'a', offset: 2, limit: 1 }, { 'work/a': '1\n2\n3\n4' }],
  ['read', { path: 'a', offset: 3, limit: 5 }, { 'work/a': '1\n2\n3\n4\n' }],
  ['read', { path: 'a', offset: 5 }, { 'work/a': '1\n2\n3\n4\n' }],
  ['read', { path: 'a', offset: 6 }, { 'work/a': '1\n2\n3\n4\n' }],
  ['read', { path: 'a', offset: 0, limit: 0 }, { 'work/a': '1\n2' }],
  ['read', { path: 'a', offset: '2', limit: null }, { 'work/a': '1\n2' }],
  ['read', { path: 'a' }, { 'work/a': many('x\n', 2000) }],
  ['read', { path: 'a' }, { 'work/a': many('x\n', 2001) }],
  ['read', { path: 'a', offset: 1500 }, { 'work/a': many('x\n', 4000) }],
  ['read', { path: 'a', limit: 3000 }, { 'work/a': many('x\n', 4000) }],
  ['read', { path: 'a' }, { 'work/a': many('é'.repeat(100) + '\n', 1000) }],
  ['read', { path: 'a', offset: 200, limit: 600 }, { 'work/a': many('é'.repeat(100) + '\n', 1000) }],
  ['read', { path: 'a' }, { 'work/a': many('x', 51200) }],
  ['read', { path: 'a' }, { 'work/a': many('x', 51201) }],
  ['read', { path: 'a' }, { 'work/a': many('é', 1000000) }],
  ['read', { path: 'gone' }, {}],
  ['read', { path: '.' }, {}],
  ['read', { path: 'a/b' }, { 'work/a': 'a' }, 'unix'],
  ['read', { path: '../out/a' }, { 'out/a': 'outside' }],
  ['read', { path: '{stage}/out/a' }, { 'out/a': 'outside' }],
  ['read', { path: '~/a' }, { 'a': 'at home' }],
  ['read', { path: '@a' }, { 'work/a': 'a' }],
  ['read', { path: 'a\u00a0b' }, { 'work/a b': 'a' }],
  ['read', { path: 'at 1 PM.txt' }, { 'work/at 1\u202fPM.txt': 'narrow' }],
  ['read', { path: "d'a" }, { 'work/d\u2019a': 'curly' }],
  ['read', { path: 'file://{stage}/out/a%20b' }, { 'out/a b': 'url' }, 'unix'],
  ['read', { path: 'a' }, { 'work/a': hex(PNG.toString('hex')) }],
  ['read', { path: 'a' }, { 'work/a': hex('89504e470d0a1a0a0000000d494844520000') }],
  ['read', { path: 'a' }, { 'work/a': bmp(2400, 30) }],
  ['read', { path: 'a' }, { 'work/a': bmp(30, 20) }],
  ['read', {}, {}],
  ['read', { path: ['a'], offset: 'x' }, {}],

  ['write', { path: 'new/deep/a', content: 'one\n' }, {}],
  ['write', { path: 'a', content: '' }, { 'work/a': 'old' }],
  ['write', { path: '../out/a', content: 'é\r\n' }, { 'out/a': 'old' }],
  ['write', { path: '~/a', content: 'x' }, { 'b': '' }],
  ['write', { path: 'a', content: 5 }, {}],
  ['write', { path: 'd', content: 'x' }, { 'work/d/a': '' }],
  ['write', { path: 'a/b', content: 'x' }, { 'work/a': '' }],

  ['edit', one('two', 'zwei'), { 'work/a': 'one\ntwo\nthree\n' }],
  ['edit', one('two', 'zwei'), { 'work/a': 'one\ntwo\ntwo\n' }],
  ['edit', one('four', 'vier'), { 'work/a': 'one\n' }],
  ['edit', one('', 'x'), { 'work/a': 'one\n' }],
  ['edit', one('one', 'one'), { 'work/a': 'one\n' }],
  ['edit', one('one', 'x'), {}],
  ['edit', { path: 'a', edits: [] }, { 'work/a': 'one\n' }],
  ['edit', { path: 'a', edits: JSON.stringify([{ oldText: 'one', newText: '1' }]) }, { 'work/a': 'one\n' }],
  ['edit', { path: 'a', edits: JSON.stringify({ oldText: 'one', newText: '1' }) }, { 'work/a': 'one\n' }],
  ['edit', { path: 'a', edits: { oldText: 'one', newText: '1' } }, { 'work/a': 'one\n' }],
  ['edit', { path: 'a', oldText: 'one', newText: '1' }, { 'work/a': 'one\n' }],
  ['edit', { path: 'a', edits: [{ oldText: 'two', newText: '2' }], oldText: 'one', newText: '1' }, { 'work/a': 'one\ntwo\n' }],
  ['edit', { path: 'a', edits: 'not json' }, { 'work/a': 'one\n' }],
  ['edit', { path: 'a', edits: [{ oldText: 'one' }] }, { 'work/a': 'one\n' }],
  ['edit', { path: 'a', edits: [{ oldText: 'one\ntwo', newText: '1' }, { oldText: 'two', newText: '2' }] }, { 'work/a': 'one\ntwo\n' }],
  ['edit', { path: 'a', edits: [{ oldText: 'three', newText: '3' }, { oldText: 'one', newText: 'two' }] }, { 'work/a': 'one\ntwo\nthree' }],
  ['edit', { path: 'a', edits: [{ oldText: 'one', newText: '1' }, { oldText: 'gone', newText: '2' }] }, { 'work/a': 'one\n' }],
  ['edit', { path: 'a', edits: [{ oldText: 'x', newText: '1' }, { oldText: 'one', newText: '2' }] }, { 'work/a': 'x x one\n' }],
  ['edit', { path: 'a', edits: [{ oldText: 'one', newText: 'one' }, { oldText: 'two', newText: 'two' }] }, { 'work/a': 'one two' }],
  ['edit', one('two\nthree', '2\n3'), { 'work/a': '\ufeffone\r\ntwo\r\nthree\r\nfour\n' }],
  ['edit', one('two\r\n', '2\r\n'), { 'work/a': 'one\ntwo\n' }],
  ['edit', one('two', '2\n3'), { 'work/a': 'one\rtwo\r' }],
  ['edit', one('b\n', ''), { 'work/a': 'a\rb\n\nc' }],
  // What a model gets wrong.
  ['edit', one('say "hi" - it\'s', 'say'), { 'work/a': 'keep \u201cthis\u201d  \nsay \u201chi\u201d \u2014 it\u2019s \u2018so\u2019  \nend\u00a0\n' }],
  ['edit', one('one\ntwo', '1\n2'), { 'work/a': 'one  \r\ntwo\t\r\nthree  \r\n' }],
  ['edit', one('ﬁne ①', 'ok'), { 'work/a': 'fine 1 x\n' }],
  ['edit', one('"a"', 'b'), { 'work/a': '\u201ca\u201d "a"\n' }],
  ['edit', one('  ', 'x'), { 'work/a': 'a\n' }],
  ['edit', { path: 'a', edits: [{ oldText: "it's", newText: 'is' }, { oldText: 'b', newText: 'c' }] }, { 'work/a': 'it\u2019s b \n\u2019 \n' }],

  ['bash', { command: 'echo one; echo two >&2 2>&1' }, {}],
  ['bash', { command: 'cat; true' }, {}],
  ['bash', { command: '[ -p /dev/stdin ] && echo pipe || echo no pipe' }, {}],
  ['bash', { command: 'printf "no end"; exit 3' }, {}],
  ['bash', { command: 'exit 4' }, {}],
  ['bash', { command: 'cat a' }, { 'work/a': 'here\n' }],
  ['bash', { command: 'kill -9 $$' }, {}, 'unix'],
  ['bash', { command: 'printf "a\\377b\\n"' }, {}],
  ['bash', { command: "printf 'x\\n%.0s' {1..2000}" }, {}],
  ['bash', { command: "printf 'x\\n%.0s' {1..2001}" }, {}],
  ['bash', { command: "printf 'x\\n%.0s' {1..3000}; exit 1" }, {}],
  ['bash', { command: "printf 'line of thirty characters 1234\\n%.0s' {1..1900}" }, {}],
  ['bash', { command: "printf 'x%.0s' {1..60000}" }, {}],
  ['bash', { command: "printf 'x%.0s' {1..300000}; printf '\\nend\\n'" }, {}],
  ['bash', { command: "printf 'é%.0s' {1..60000}; printf '\\n\\n'" }, {}],
  ['bash', { command: 'echo a; sleep 30', timeout: 1.5 }, {}],
  ['bash', { command: 'sleep 30', timeout: 1 }, {}],
  ['bash', { command: 'echo a', timeout: '30' }, {}],
  // The background process holds the output, runs on after the answer and cannot write any more.
  // The second command looks at it.
  ['bash', {
    command: '(sleep 1; /bin/echo late 2>c && echo open >b || echo closed >b) & echo a',
    next: 'until [ -s b ]; do sleep 0.1; done; cat b',
  }, {}],
  ['bash', { command: 'echo a', timeout: 0 }, {}],
  ['bash', { command: 'echo a', timeout: 2147484 }, {}],
];

function contents(file) {
  if (typeof file === 'string') return file;
  if (file.repeat !== undefined) return file.repeat.repeat(file.times);
  return Buffer.concat([Buffer.from(file.hex, 'hex'), Buffer.alloc(file.zeros ?? 0)]);
}

/** The middle of a long text is only counted. */
const short = text => text.length <= 1000 ? text
  : { bytes: Buffer.byteLength(text), start: text.slice(0, 200), end: text.slice(-300) };

async function definitions(cwd) {
  return [
    (await load('read.js')).createReadToolDefinition(cwd),
    (await load('bash.js')).createBashToolDefinition(cwd),
    (await load('edit.js')).createEditToolDefinition(cwd),
    (await load('write.js')).createWriteToolDefinition(cwd),
  ];
}

async function run([name, { next, ...args }, files, only], stage) {
  if (homedir() !== stage) throw new Error('this is not the home directory of the case');
  const { validateToolArguments } = await import(
    path.join(realpathSync(path.join(installed, '..', 'pi-ai')), 'dist/utils/validation.js'));
  const inStage = value => JSON.parse(JSON.stringify(value).replaceAll('{stage}', stage));
  const outOfStage = text => text
    .replaceAll(new RegExp(`${stage}/pi-bash-[0-9a-f]+\\.log`, 'g'), '{saved}').replaceAll(stage, '{stage}');
  for (const directory of ['work', 'out']) mkdirSync(path.join(stage, directory));
  for (const [file, content] of Object.entries(files)) {
    mkdirSync(path.dirname(path.join(stage, file)), { recursive: true });
    writeFileSync(path.join(stage, file), contents(content));
  }
  const tool = (await definitions(path.join(stage, 'work'))).find(tool => tool.name === name);
  const entry = { tool: name, arguments: args, files, ...(only === undefined ? {} : { only }) };
  try {
    const prepared = tool.prepareArguments?.(inStage(args)) ?? inStage(args);
    const call = { type: 'toolCall', id: '1', name, arguments: prepared };
    const result = await tool.execute('1', validateToolArguments(tool, call));
    entry.failed = result.isError ?? false;
    entry.text = short(outOfStage(result.content[0].text));
    if (next !== undefined) {
      const second = await tool.execute('2', { command: next });
      entry.next = { command: next, failed: second.isError ?? false, text: second.content[0].text };
    }
    const image = result.content[1];
    if (image !== undefined) entry.image = image.mimeType;
  } catch (error) {
    entry.failed = true;
    entry.text = short(outOfStage(error.message));
  }
  if (name === 'write' || name === 'edit') {
    const file = path.posix.normalize(path.posix.join('work', args.path)).replace(/^work\/~\//, '');
    try {
      entry.after = { [file]: readFileSync(path.join(stage, file), 'utf8') };
    } catch {
      entry.after = {};
    }
  }
  return entry;
}

if (process.argv[3] !== undefined) {
  console.log(JSON.stringify(await run(cases[Number(process.argv[3])], process.argv[4])));
} else {
  const golden = cases.map((_, index) => {
    const stage = realpathSync(mkdtempSync(path.join(tmpdir(), 'pi-golden-')));
    try {
      const env = { ...process.env, HOME: stage, TMPDIR: stage };
      const args = [import.meta.filename, process.argv[2], String(index), stage];
      return JSON.parse(execFileSync(process.execPath, args, { env, maxBuffer: 1 << 24 }));
    } finally {
      rmSync(stage, { recursive: true });
    }
  });
  const { version } = JSON.parse(readFileSync(path.join(installed, 'package.json'), 'utf8'));
  const write = (file, value) =>
    writeFileSync(path.join(import.meta.dirname, file), JSON.stringify(value, null, 2) + '\n');
  write('cases.json', { source: `@earendil-works/pi-coding-agent ${version}`, cases: golden });
  write('../../src/tools/definitions.json', (await definitions('/')).map(({ name, description, parameters }) =>
    ({ name, description, inputSchema: parameters })));
}
