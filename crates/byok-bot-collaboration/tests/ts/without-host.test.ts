// The rule calls of the three tests of the TypeScript SDK that SKIPPED in export.ts names because
// they start a Host. export.ts puts this file beside the rules, so it calls the rules of the pinned
// commit. The ledger is a plain object: no Host, no server and no file.
import { it } from 'vitest';
import { hash, type LedgerState } from '@byok-sdk/server/execution-core';
import { syncHead, syncTail } from './adapter-steps';
import { admitUserInput } from './coalesce';
import { syncTurnInLedger } from './commit';
import { intentRows } from './intents';
import { template } from './k4-fixtures.test-support';
import { intentFor, stateOf } from './model';
import { COALESCE_DEFAULTS, coalescePolicy, type CoalescePolicy } from './rules/coalesce';
import { commitCommand } from './rules/commands';
import { collaborationDue } from './rules/due';
import { admitDeviceSlot, DEVICE_CONCURRENCY } from './rules/priority';
import { autoCloseIdleThreads } from './rules/thread-actions';
import { addMainThread, mainThreadId } from './rules/threads';
import { dispatchRow } from './thread-scheduling';

const POLICIES: [Partial<CoalescePolicy>, number][] = [
  [{}, 32_768], [{}, 16_384],
  [{ windowMs: 999 }, 32_768], [{ windowMs: 1000.5 }, 32_768], [{ windowMs: 60_000 }, 32_768], [{ windowMs: 60_001 }, 32_768],
  [{ maxItems: 1 }, 32_768], [{ maxItems: 2 }, 32_768], [{ maxItems: 17 }, 32_768],
  [{ maxBytes: 1023 }, 32_768], [{ maxBytes: 8193 }, 32_768], [{ maxBytes: 1024 }, 4096], [{ maxBytes: 4096 }, 16_384],
  [{ windowMs: 1000, maxItems: 16, maxBytes: 1024 }, 32_768],
];
it('checks the limits of a policy', () => {
  for (const [options, context] of POLICIES) try { coalescePolicy(options, context); } catch { /* record.ts wrote the error down. */ }
});

/** One message to an idle Bot, and what a Host asks the rules in the two passes after it. */
function passes(key: string, request: string, contextMaxBytes: number, policy?: CoalescePolicy) {
  const s = { sequence: 0, scanSequence: 0, intents: {}, executions: {}, routines: {}, occurrences: {}, slots: {}, outbox: {}, applied: {},
    application: {}, scanWake: null } as LedgerState;
  const state = stateOf(s.application), execution = template('device'), now = Date.now(), threadId = mainThreadId('main'), publish = () => {};
  const store = { tenant: 'coalesce-test', hasTombstone: () => false } as unknown as Parameters<typeof syncTurnInLedger>[0], rows = { isRetired: () => false } as Parameters<typeof syncTurnInLedger>[2];
  state.team.bots.main = { id: 'main', name: 'main', role: 'Bot', persona: '', model: 'default', mainBot: true, archived: false, revision: '1',
    readyRevision: '1', execution };
  addMainThread(state, 'main', now);
  commitCommand(state, { scope: store.tenant, commandId: hash(['input', threadId, key]), command: { kind: 'input', threadId, key, request, sender: 'owner' } },
    { scope: store.tenant, recordCallbacks: false, archived: () => undefined, admitted: () => {} },
    { now: () => now, publish, intents: intentRows(s), admitInput: fields => admitUserInput(state, fields, policy, now) });
  const pass = () => {
    syncHead(state, policy, now, publish);
    for (const turn of Object.values(state.turns)) {
      syncTurnInLedger(store, s, rows, turn, { now, models: ['default'], routines: [], historyMode: false,
        limits: { turnLimit: 12, contextMaxBytes, instructionMaxBytes: 65_536 } }, () => ({ execution, provider: 'default', account: null }));
    }
    autoCloseIdleThreads(state, { intent: intentRows(s).intent, submitted: id => (intentFor(s, id)?.attempts ?? 0) > 0 }, now, publish);
    syncTail(state, s, now, publish);
    collaborationDue(state);
  };
  pass();
  for (const intent of Object.values(s.intents)) {
    const admit = () => admitDeviceSlot(dispatchRow(s, state, intent), Object.values(s.intents).map(row => dispatchRow(s, state, row)), DEVICE_CONCURRENCY);
    admit();
    // The Host submits it.
    intent.phase = 'inflight'; intent.attempts++;
    s.executions[intent.taskId]!.submission = 'uncertain';
    admit();
  }
  pass();
}
it('takes the first message of an idle Bot, with and without joining', () => {
  passes('first', 'Plan my day', 32_768);
  passes('first', 'Plan my day', 32_768, COALESCE_DEFAULTS);
});
it('blocks a message that is larger than the context', () => passes('too-large', 'z'.repeat(5000), 4096, { ...COALESCE_DEFAULTS, maxBytes: 1024 }));
