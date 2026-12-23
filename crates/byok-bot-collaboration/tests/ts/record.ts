// Runs before the tests of the TypeScript SDK. It wraps the exported rules and appends one line per
// call from outside: the arguments, the state before and after, and the result or the error.
import { mock, setSystemTime } from 'bun:test';
import { appendFileSync } from 'node:fs';
import { join } from 'node:path';

const rules = join(process.cwd(), 'src/rules');
const out = process.env.CALLS!;
let depth = 0;
// Some tests read the clock. A clock that stands still gives the same file each time.
setSystemTime(new Date(1_800_000_000_000));

type Json = null | boolean | number | string | Json[] | { [key: string]: Json };
const sorted = (value: unknown): Json => {
  if (value === null || typeof value !== 'object') return value === undefined ? null : value as Json;
  if (Array.isArray(value)) return value.map(sorted);
  if (value instanceof Set) return [...value].map(sorted);
  if (value instanceof Map) return [...value].map(sorted);
  return Object.fromEntries(Object.entries(value).filter(([, item]) => item !== undefined && typeof item !== 'function')
    .sort(([a], [b]) => (a < b ? -1 : 1)).map(([key, item]) => [key, sorted(item)]));
};
/** What the functions among the arguments say about each turn. */
const facts = (state: any, source: any) => {
  if (!source || typeof source !== 'object') return undefined;
  const ask = (name: string) => typeof source[name] === 'function'
    ? Object.fromEntries(Object.keys(state?.turns ?? {}).map(id => [id, source[name](id)])) : undefined;
  return { intent: ask('intent'), submitted: ask('submitted'), started: ask('executionStarted'), retired: ask('retired'),
    failure: ask('failure'), memory: ask('memoryWarning'), usages: ask('executionUsages') };
};

/** Only the rows that a case is about, so that the file stays readable. */
interface Case { args: unknown; state?: any; thread?: string; root?: string; open?: boolean }
type Read = (...args: any[]) => Case | false;
const plain: Read = (...args) => ({ args });
const onRoot: Read = (state, root, ...args) => ({ state, root, args: { root, rest: args } });
const onThread: Read = (state, thread, ...args) => ({ state, thread, args: { thread, rest: args } });
/** The owner commands that have a rule in the crate. */
const KINDS = new Set(['input', 'cancel_turn', 'rename_thread', 'close_thread', 'reopen_thread', 'mark_thread_viewed', 'review_thread', 'open_thread']);
const { inactive } = await import(join(rules, 'team.ts'));
const WATCHED: Record<string, Record<string, Read>> = {
  coalesce: {
    coalescePolicy: plain,
    admitUserInput: (state, input, given, policy, now) => ({ state, thread: input.threadId, args: { input, given, policy, now } }),
    sealAtBoundary: (state, bot, thread) => ({ state, args: { bot, thread } }),
    sealDueBatches: (state, factsOf, policy, now) => ({ state, args: { policy, now,
      bots: Object.values<any>(state.inputBatches ?? {}).map(batch => factsOf(batch.botId, batch.threadId) ?? null) } }),
    sealBatchForCancel: (state, id) => ({ state, args: { id } }),
  },
  threads: { threadStatus: (thread, given) => ({ args: { thread, facts: given } }) },
  'thread-actions': {
    openOwnerThread: (_state, bot, input, now) => ({ args: { bot, input, now } }),
    reopenThread: onThread, renameThread: onThread, markThreadViewed: onThread, applyThreadReview: onThread,
    autoCloseDue: state => ({ state, args: {} }),
    closeThread: (state, thread, now, source, _publish, routineOpen) =>
      ({ state, thread, args: { thread, now, routineOpen, facts: facts(state, source) } }),
    autoCloseIdleThreads: (state, source, now) => ({ state, args: { now, facts: facts(state, source) } }),
    recordThreadSession: (state, turn, session) => ({ state, thread: turn.threadId, args: { turn: turn.id, session } }),
  },
  turn: { addTurn: (state, turn) => ({ state, thread: turn.threadId, open: true, args: turn }) },
  priority: {
    userFirst: (rows, ...args) => ({ args: [rows.map(({ id, agent, attempts, phase, sequence }: any) => ({ id, agent, attempts, phase, sequence })), ...args] }),
    admitDeviceSlot: (intent, rows, limit) => ({ args: [intent, [...rows], limit] }) },
  budget: {
    rootBudgetPolicy: plain, reserveRootBudget: onRoot, releaseRootBudget: onRoot, settleRootBudget: onRoot,
    rootBudgetSpent: onRoot, rootBudgetExhausted: onRoot,
  },
  sync: { syncTurn: (state, turn, source, options) =>
    ({ state, thread: turn.threadId, root: turn.root, args: { turn: turn.id, now: options.now,
      active: !inactive(state.team.bots[turn.botId]), facts: facts(state, source) } }) },
  'terminal-facts': { retryDeclinedResume: (state, turn, ...args) => ({ state, thread: turn.threadId, args: { turn: turn.id, rest: args } }) },
  commands: {
    commitCommand: (state, { command }, _store, ports) => KINDS.has(command.kind) && ({ state,
      args: { command, now: ports.now?.(), facts: facts(state, { ...ports.intents, submitted: ports.submitted }) } }),
  },
};
const rows = ({ state, thread, root, open }: Case) => {
  if (state === undefined) return undefined;
  const pick = (table: any, keep: (row: any) => boolean) => table && Object.fromEntries(Object.entries(table).filter(([, row]) => keep(row)));
  const here = (row: any) => thread === undefined || row.threadId === thread;
  if (root !== undefined && thread === undefined) return sorted({ budgets: pick(state.budgets, row => row === state.budgets[root]) });
  const lean = (table: any) => table && Object.fromEntries(Object.entries<any>(table).map(([id, { request: _request, outcome: _outcome, ...row }]) => [id, row]));
  const turns = lean(pick(state.turns, row => here(row) && !(open && row.conclusion))), ofTurn = (row: any) => turns !== undefined && Object.hasOwn(turns, row.turnId);
  return sorted({ threads: pick(state.threads, row => thread === undefined || row.id === thread), threadViews: state.threadViews, turns,
    inputs: open ? undefined : pick(state.inputs, here), inputBatches: lean(pick(state.inputBatches, here)), cards: pick(state.cards, ofTurn), questions: pick(state.questions, ofTurn),
    threadCleanups: pick(state.threadCleanups, here), sequence: state.sequence,
    ...(root === undefined ? {} : { budgets: pick(state.budgets, row => row === state.budgets[root]) }) });
};

const ended = (state: any, turn: any) => state.turns[turn.id]?.conclusion !== undefined;

for (const [name, functions] of Object.entries(WATCHED)) {
  const path = join(rules, `${name}.ts`);
  const module = { ...await import(path) };
  for (const [key, read] of Object.entries(functions)) {
    const original = module[key];
    if (typeof original !== 'function') throw new Error(`No function ${name}.${key}`);
    module[key] = (...args: unknown[]) => {
      if (depth > 0) return original(...args);
      depth++;
      try {
        const call = read(...args);
        if (!call) return original(...args);
        const before = rows(call), given = sorted(call.args);
        const write = (rest: object) => appendFileSync(out, JSON.stringify(sorted({ rule: key, args: given, before, after: rows(call), ...rest })) + '\n');
        try {
          const result = original(...args);
          // Most turns that are looked at do not end. Those calls state nothing.
          if (!(key === 'syncTurn' && !ended(call.state, args[1])) && !(key === 'retryDeclinedResume' && args[2] === undefined)) write({ result: result ?? null });
          return result;
        } catch (error: any) {
          write({ error: error.code ?? error.message });
          throw error;
        }
      } finally { depth--; }
    };
  }
  mock.module(path, () => module);
}
