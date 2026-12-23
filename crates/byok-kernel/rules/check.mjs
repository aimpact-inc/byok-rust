// Reads attempt.json without any Rust and checks every row. Run: node check.mjs [file] (or bun).
import { readFileSync } from 'node:fs';
import { isDeepStrictEqual as same } from 'node:util';

const path = process.argv[2] ?? new URL('attempt.json', import.meta.url);
const { format, maxCommits, attempt, offer, commands, states } = JSON.parse(readFileSync(path, 'utf8'));
const fail = (message) => { throw new Error(message); };
if (format !== 1) fail(`unknown format ${format}`);

// The whole reader: table[state][command] is the decision.
const table = states.map((state, s) => {
  const row = new Array(commands.length);
  for (const { commands: indices, ...decided } of state.on) {
    for (const c of indices) {
      if (c >= commands.length || row[c]) fail(`state ${s}: command ${c} is unknown or decided twice`);
      row[c] = decided;
    }
  }
  if (Object.keys(row).length !== commands.length) fail(`state ${s} does not decide every command`);
  return row;
});

const OPEN = ['offered', 'claimed', 'running'];
const holder = (s) => (['claimed', 'running'].includes(states[s].phase.phase) ? states[s].phase.executor : undefined);
const depth = new Map(); // commits after a state, at most
const longest = (s, seen = new Set()) => {
  if (seen.has(s)) fail(`state ${s} is on a cycle`);
  if (!depth.has(s)) {
    seen.add(s);
    const next = table[s].filter((d) => d.decision === 'commit').map((d) => 1 + longest(d.next, seen));
    seen.delete(s);
    depth.set(s, Math.max(0, ...next));
  }
  return depth.get(s);
};

const reached = new Set([offer.next]);
const queue = [offer.next];
let rows = 0;
for (const s of queue) {
  const { phase, outcome } = states[s];
  if ((outcome === null) !== OPEN.includes(phase.phase)) fail(`state ${s}: outcome does not fit the phase`);
  table[s].forEach((decided, c) => {
    const command = commands[c];
    const row = `state ${s}, command ${c}`;
    rows += 1;
    if (command.by && command.by !== attempt.installation && decided.refusal !== 'WrongInstallation') {
      fail(`${row}: another installation is not refused`);
    }
    if (decided.decision === 'refuse') return decided.refusal || fail(`${row}: no refusal`);
    if (decided.decision === 'replay') return;
    if (decided.decision !== 'commit' || !states[decided.next]) fail(`${row}: bad decision`);
    const next = states[decided.next];
    if (table[decided.next][c].decision !== 'replay') fail(`${row}: applying it twice writes twice`);
    if (outcome !== null && !same(outcome, next.outcome)) fail(`${row}: the outcome changes`);
    if (holder(s) && holder(decided.next) && holder(s) !== holder(decided.next)) fail(`${row}: the claim moves`);
    if (next.outcome?.status === 'completed' && phase.phase !== 'running') fail(`${row}: completed without running`);
    if (!reached.has(decided.next)) {
      reached.add(decided.next);
      queue.push(decided.next);
    }
    return undefined;
  });
}
if (reached.size !== states.length) fail(`${states.length - reached.size} states cannot be reached from the offer`);
if (longest(offer.next) !== maxCommits) fail(`longest history is ${longest(offer.next)}, not ${maxCommits}`);
console.log(`ok: ${states.length} states, ${commands.length} commands, ${rows} rows`);
