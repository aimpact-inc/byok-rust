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
interface Case { args: unknown; state?: any; thread?: string; root?: string; open?: boolean; card?: any;
  /** The rows of a case that is about more than one thread. */
  look?: () => unknown;
  /** The arguments to call the rule with, when they have to be watched too. */
  call?: unknown[] }
type Read = (...args: any[]) => Case | false;
const plain: Read = (...args) => ({ args });
const onRoot: Read = (state, root, ...args) => ({ state, root, args: { root, rest: args } });
const onThread: Read = (state, thread, ...args) => ({ state, thread, args: { thread, rest: args } });
const ONLY_ASKS = process.env.ONLY_ASKS !== undefined;
/** The owner commands that have a rule in the crate. */
const KINDS = new Set([...(ONLY_ASKS ? [] : ['input', 'cancel_turn', 'rename_thread', 'close_thread', 'reopen_thread', 'mark_thread_viewed', 'review_thread', 'open_thread']),
  'answer', 'decide', 'cancel_card']);
/** The thread of the question or the card that an owner command names. */
const askedIn = (state: any, command: any) => {
  const row = command.kind === 'answer' ? state.questions[command.questionId] : state.cards?.[command.cardId];
  return state.turns?.[row?.turnId]?.threadId;
};
const onCard: Read = (card, ...args) => ({ card, args });
/** A step for all rows states nothing when no row is asked about. */
const onAsks = (table: string): Read => (state, ...args) => Object.keys(state[table] ?? {}).length > 0 && ({ state, args });
/** The messages of a turn, and what it quotes itself. */
const messages = (state: any, turn: any) => ({ id: turn.id, botId: turn.botId, threadId: turn.threadId, source: turn.source, authority: turn.authority, forwardedFrom: turn.forwardedFrom,
  messages: (turn.inputIds ?? [turn.id]).map((id: string) => ({ id, text: state.inputs?.[id]?.request ?? turn.request })) });
/** The turn that does something, and those that wrote the messages which it names. */
const said = (state: any, turn: any, items: any[]) => Object.values<any>(state.turns)
  .filter(row => row.id === turn.id || items.some(item => (row.inputIds ?? [row.id]).includes(item.messageRef))).map(row => messages(state, row));
/** The reactions to each message, without the hash that TS uses as a key. */
const reactions = (state: any) => Object.fromEntries(Object.values<any>(state.turns).map(turn => [turn.id,
  Object.fromEntries((turn.inputIds ?? [turn.id]).map((id: string) => [id, state.reactions?.[reactionMessageKey({ turnId: turn.id, inputId: id })]]).filter(([, given]: any) => given))])
  .filter(([, given]) => Object.keys(given as object).length));
/** The owner passes something on. The first turn is the quoted one, and the others are those that it quotes. */
const onForward: Read = (state, ref, target) => {
  const quoted: any[] = [];
  for (let turn = state.turns[ref.turnId]; turn; turn = turn.forwardedFrom && state.turns[turn.forwardedFrom.turnId]) {
    quoted.push({ ...messages(state, turn), conclusion: turn.conclusion, replies: Object.values<any>(state.replies).filter(reply => reply.turnId === turn.id).map(reply => reply.contentHash) });
  }
  const known = new Set(Object.keys(state.turns));
  const look = () => ({ threads: { [target.threadId]: state.threads[target.threadId] }, turns: Object.fromEntries(Object.entries(state.turns).filter(([id]) => !known.has(id))) });
  return { look, args: { ref, target, quoted } };
};
/** What `main` has heard about other threads, without the text. Without a report, only a new one states something. */
const onReports = (args: (rest: any[]) => unknown): Read => (state, ...rest) => {
  const look = () => ({ reports: Object.values<any>(state.mailbox?.reports ?? {}).map(({ summary: _summary, reason: _reason, id: _id, ...report }) => report),
    turns: Object.fromEntries(Object.values<any>(state.turns).filter(turn => turn.source === 'thread_report')
      .map(({ id, root, authority, conclusion }) => [id, { root, authority, conclusion }])) });
  return look().reports.length > 0 || rest.length > 3 ? { look, args: args(rest) } : false;
};
/** What a turn does to other threads, or how it goes on. One item, because each stands for itself except for its place. */
const onDeeds = (kind: string, given: (args: any[]) => { now?: number; gate?: any; available?: any; runtimeOf?: any; budget?: any; accept: number; outcome: number }): Read => (...args) => {
  const [state, turn] = args, { now, gate, available, runtimeOf, budget, accept, outcome } = given(args);
  const items = [args[outcome][kind] ?? []].flat();
  if (!items.length || !state.budgets) return false;
  const named = new Set([turn.threadId, ...items.map((item: any) => item.threadId)]), known = new Set(Object.keys(state.turns)), all = new Set(Object.keys(state.threads));
  const notes: unknown[] = [];
  const call = [...args];
  // The index says which item a refusal is about: the rules ask about them in order.
  call[accept] = (action: string, work: () => void) => args[accept](action, () => {
    try { work(); notes.push('ok'); } catch (error: any) { notes.push(error.code ?? error.message); throw error; }
  });
  if (gate) call[args.indexOf(gate)] = { ...gate, record: (...rest: any[]) => { notes.push('observed'); gate.record(...rest); } };
  const look = () => ({ notes: [...notes], budget: state.budgets[turn.root], ...(kind === 'react' ? { reactions: reactions(state) } : {}),
    threads: Object.fromEntries(Object.entries<any>(state.threads).filter(([id]) => named.has(id) || !all.has(id))),
    turns: Object.fromEntries(Object.entries<any>(state.turns).filter(([id]) => !known.has(id))) });
  return { look, call, args: { items, now, ...(['forward_to_thread', 'react'].includes(kind) ? { said: said(state, turn, items) } : {}), budget, autonomy: gate?.autonomy,
    turn: { id: turn.id, root: turn.root, source: turn.source, authority: turn.authority, threadId: turn.threadId, botId: turn.botId },
    providers: items.map((item: any) => item.provider).filter(provider => provider && available?.(turn.botId, provider)),
    active: activeThreads(state, turn.botId, runtimeOf).length } };
};
const { activeThreads, reactionMessageKey } = await import(join(rules, 'threads.ts'));
const { inactive } = await import(join(rules, 'team.ts'));
const activeBots = (state: any) => Object.keys(state.team.bots).filter(id => !inactive(state.team.bots[id]));
const WATCHED: Record<string, Record<string, Read>> = {
  coalesce: {
    coalescePolicy: plain,
    admitUserInput: (state, input, given, policy, now) => ({ state, thread: input.threadId, args: { input, given, policy, now } }),
    sealAtBoundary: (state, bot, thread) => ({ state, args: { bot, thread } }),
    sealDueBatches: (state, factsOf, policy, now) => ({ state, args: { policy, now,
      bots: Object.fromEntries(Object.values<any>(state.inputBatches ?? {}).map(batch => [batch.id, factsOf(batch.botId, batch.threadId) ?? null])) } }),
    sealBatchForCancel: (state, id) => ({ state, args: { id } }),
  },
  threads: { threadStatus: (thread, given) => ({ args: { thread, facts: given } }) },
  'thread-actions': {
    applyOpenThread: onDeeds('open_thread', a => ({ outcome: 3, now: a[4], accept: 5, gate: a[6], available: a[7], runtimeOf: a[8], budget: a[9] })),
    applyMessageThread: onDeeds('message_thread', a => ({ outcome: 3, accept: 4, now: a[5], budget: a[6] })),
    applyContinueThread: onDeeds('continue_thread', a => ({ outcome: 3, now: a[4], accept: 5, budget: a[6] })),
    applyRetitleThread: onDeeds('retitle_thread', () => ({ outcome: 2, accept: 3 })),
    applyRetargetThread: onDeeds('retarget_thread', a => ({ outcome: 2, accept: 3, available: a[4] })),
    applyBotForward: onDeeds('forward_to_thread', a => ({ outcome: 2, accept: 3, now: a[4], budget: a[5] })),
    applyBotReact: onDeeds('react', () => ({ outcome: 2, accept: 3 })),
    ownerForward: onForward,
    reopenThread: onThread, renameThread: onThread, markThreadViewed: onThread, applyThreadReview: onThread,
    autoCloseDue: state => ({ state, args: {} }),
    closeThread: (state, thread, now, source, _publish, routineOpen) =>
      ({ state, thread, args: { thread, now, routineOpen, facts: facts(state, source) } }),
    autoCloseIdleThreads: (state, source, now) => ({ state, args: { now, facts: facts(state, source) } }),
    recordThreadSession: (state, turn, session) => ({ state, thread: turn.threadId, args: { turn: turn.id, session } }),
  },
  mailbox: {
    recordThreadTurnReport: onReports(([turn, status, , now]) => ({ now, turn: { id: turn.id, root: turn.root, authority: turn.authority, threadId: turn.threadId, conclusion: turn.conclusion },
      status: status.status, memory: status.memoryWarning?.paths })),
    flushThreadReports: onReports(([, now]) => ({ now })),
    consumeRootReports: onReports(([turn, , now]) => ({ now, turn: { id: turn.id, root: turn.root } })),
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
  cards: {
    expireCards: onAsks('cards'), expireCardRuns: onAsks('cards'), reportCardDecisions: state => onAsks('cards')(state),
    startCardRun: onCard, endCardRun: onCard, settleCardRun: onCard, cancelCardRun: onCard, settleCardCall: onCard,
  },
  questions: {
    expireQuestions: (state, now) => ({ state, args: { now, active: activeBots(state) } }),
    questionDue: state => ({ state, args: { active: activeBots(state) } }),
    recordQuestionAnswer: (state, question, answer, by, now) =>
      ({ state, thread: state.turns[question.turnId]?.threadId, args: { question: question.id, answer, by, now } }),
  },
  outcome: {
    applyTurnOutcome: (state, id, task, { ask_user, confirmable_action, propose_rule }, ports) => {
      const turn = state.turns[id];
      if (!turn || !(ask_user || confirmable_action || propose_rule)) return false;
      return { state, thread: turn.threadId, args: { turn: id, task, ask_user, confirmable_action, propose_rule, now: ports.now(),
        active: !inactive(state.team.bots[turn.botId]), rule: ports.matchStandingRule?.(turn.botId, confirmable_action?.[0].action) } };
    },
  },
  commands: {
    commitCommand: (state, { command }, _store, ports) => KINDS.has(command.kind) && ({ state, thread: askedIn(state, command),
      args: { command, now: ports.now?.(), facts: facts(state, { ...ports.intents, submitted: ports.submitted }) } }),
  },
};
const rows = ({ state, thread, root, open, card, look }: Case) => {
  if (look !== undefined) return sorted(look());
  if (card !== undefined) return sorted({ card });
  if (state === undefined) return undefined;
  const pick = (table: any, keep: (row: any) => boolean) => table && Object.fromEntries(Object.entries(table).filter(([, row]) => keep(row)));
  const here = (row: any) => thread === undefined || row.threadId === thread;
  if (root !== undefined && thread === undefined) return sorted({ budgets: pick(state.budgets, row => row === state.budgets[root]) });
  const lean = (table: any) => table && Object.fromEntries(Object.entries<any>(table).map(([id, { request: _request, outcome: _outcome, ...row }]) => [id, row]));
  const turns = lean(pick(state.turns, row => here(row) && !(open && row.conclusion))), ofTurn = (row: any) => turns !== undefined && Object.hasOwn(turns, row.turnId);
  return sorted({ threads: pick(state.threads, row => thread === undefined || row.id === thread), threadViews: state.threadViews, turns,
    inputs: open ? undefined : pick(state.inputs, here), inputBatches: lean(pick(state.inputBatches, here)), cards: pick(state.cards, ofTurn), questions: pick(state.questions, ofTurn),
    ...(state.rejected?.length ? { rejected: pick(state.rejected, here) } : {}), threadCleanups: pick(state.threadCleanups, here), sequence: state.sequence,
    ...(root === undefined ? {} : { budgets: pick(state.budgets, row => row === state.budgets[root]) }) });
};

// The recording runs on machines where no Host may start. A new test that needs one fails here, and
// SKIPPED in export.ts has to name it.
const server = join(process.cwd(), '../server/src/index.ts'), serverModule = { ...await import(server) };
mock.module(server, () => ({ ...serverModule, createByokServer: () => { throw new Error('The recording starts no Host'); } }));

const ended = (state: any, turn: any) => state.turns[turn.id]?.conclusion !== undefined;

for (const [name, functions] of Object.entries(WATCHED)) {
  if (ONLY_ASKS && !['cards', 'questions', 'outcome', 'commands'].includes(name)) continue;
  const path = join(rules, `${name}.ts`);
  const module = { ...await import(path) };
  for (const [key, read] of Object.entries(functions)) {
    const original = module[key];
    if (typeof original !== 'function') throw new Error(`No function ${name}.${key}`);
    module[key] = (...args: unknown[]) => {
      if (depth > 0) return original(...args);
      // The rules that an outcome or one of its actions calls are cases of their own.
      const nested = key === 'ownerForward' || (key.startsWith('apply') && key !== 'applyThreadReview') ? 0 : 1;
      depth += nested;
      try {
        const call = read(...args);
        if (!call) return original(...args);
        const before = rows(call), given = sorted(call.args);
        const write = (rest: object) => appendFileSync(out, JSON.stringify(sorted({ rule: key, args: given, before, after: rows(call), ...rest })) + '\n');
        try {
          const result = original(...(call.call ?? args));
          // Most turns that are looked at do not end. Those calls state nothing.
          if (!(key === 'syncTurn' && !ended(call.state, args[1])) && !(key === 'retryDeclinedResume' && args[2] === undefined)) write({ result: result ?? null });
          return result;
        } catch (error: any) {
          write({ error: error.code ?? error.message });
          throw error;
        }
      } finally { depth -= nested; }
    };
  }
  mock.module(path, () => module);
}
