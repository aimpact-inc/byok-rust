// Reads the rule files without any Rust and checks every row against what the rules promise.
// Run: node check.mjs [folder] (or bun).
import { readFileSync } from 'node:fs';
import { isDeepStrictEqual as same } from 'node:util';

const folder = process.argv[2] ? `${process.argv[2]}/` : new URL('.', import.meta.url);
const fail = (message) => { throw new Error(message); };
const read = (name) => {
  const file = JSON.parse(readFileSync(typeof folder === 'string' ? folder + name : new URL(name, folder), 'utf8'));
  if (file.format !== 1) fail(`${name}: unknown format ${file.format}`);
  return file;
};
const last = (list) => list[list.length - 1];

// The whole reader of attempt.json and device.json: table[state][command] is the decision.
const tableOf = ({ states, commands }) => states.map(({ on }, s) => {
  const row = new Array(commands.length);
  for (const { commands: indices, ...decided } of on) {
    for (const c of indices) {
      if (c >= commands.length || row[c]) fail(`state ${s}: command ${c} is unknown or decided twice`);
      row[c] = decided;
    }
  }
  if (Object.keys(row).length !== commands.length) fail(`state ${s} does not decide every command`);
  return row;
});

// Returns what an attempt does with a command, for the check of the runs.
function checkAttempt() {
  const file = read('attempt.json');
  const { maxCommits, attempt, offer, commands, states } = file;
  const table = tableOf(file);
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
      if (next.outcome?.status === 'completed' && !holder(s)) fail(`${row}: completed without a claim`);
      if (!reached.has(decided.next)) {
        reached.add(decided.next);
        queue.push(decided.next);
      }
      return undefined;
    });
  }
  if (reached.size !== states.length) fail(`${states.length - reached.size} states cannot be reached from the offer`);
  if (longest(offer.next) !== maxCommits) fail(`longest history is ${longest(offer.next)}, not ${maxCommits}`);
  console.log(`ok: attempt.json, ${states.length} states, ${commands.length} commands, ${rows} rows`);

  const text = (value) => JSON.stringify(value);
  const stateOf = new Map(states.map(({ phase }, s) => [text(phase), s]));
  const commandOf = new Map(commands.map((command, c) => [text(command), c]));
  return (phase, command) => {
    const decided = table[stateOf.get(text(phase))]?.[commandOf.get(text(command))];
    if (!decided) fail(`attempt.json has no row for ${text(command)} in ${text(phase)}`);
    return decided.decision === 'commit' ? { ...decided, next: states[decided.next].phase } : decided;
  };
}

function checkRun(attemptDoes) {
  const { maxTime, times, submission, submissions, forgets, commands, states } = read('run.json');
  const deadline = (run) => run.submitted + run.submission.wait;
  const holds = (phase) => !['queued', 'ended'].includes(phase.phase);
  const awaits = (phase) => ['offered', 'working', 'stopping'].includes(phase.phase);
  // attempt.json has no cancellation that says `expired`. No rule reads the reason.
  const named = (value) => JSON.parse(JSON.stringify(value).replaceAll('"expired"', '"cancel-a"'));
  const offerOf = ({ id, agent }) => ({ type: 'offer', attempt: id, agent });

  // A new attempt belongs to the run that offers it, and nobody else offers one.
  const checkStarted = ({ runs, started }, row, now, before) => {
    const offering = runs.filter((run) => run.phase.phase === 'offered');
    if (offering.length !== (started ? 1 : 0)) fail(`${row}: an offer without an attempt, or the reverse`);
    if (!started) return;
    const [run] = offering;
    const { id, submission: asked, attempts, submitted } = before(run.id);
    const expected = {
      id: `${id}.${attempts + 1}`, run: id, installation: asked.installation, agent: asked.agent, phase: { phase: 'offered' },
    };
    if (!same(started, expected)) fail(`${row}: not the next attempt of the run`);
    if (now >= submitted + asked.wait) fail(`${row}: an attempt starts after the deadline`);
  };

  const checkCommit = (state, command, now, decided, row) => {
    const { queue, run, attempt, next } = state;
    const id = run.submission.id;
    const writes = (name) => decided.runs.find((written) => written.id === name);
    const mine = writes(id);
    const after = mine?.phase ?? run.phase;
    const attemptAfter = decided.attempt ?? attempt?.phase;
    // The revision of the queue guards its runs.
    if ((decided.queue === null) !== (decided.runs.length === 0)) fail(`${row}: the queue and the runs are not written together`);
    if (decided.queue && decided.queue.last !== queue.last) fail(`${row}: a position is given twice`);
    if (run.phase.phase === 'ended' && decided.queue) fail(`${row}: a run that ended changes`);

    const known = (name) => {
      const found = [run, next].find((candidate) => candidate?.submission.id === name) ?? fail(`${row}: writes an unknown run`);
      return { ...found, id: name };
    };
    for (const { id: name, attempts, phase, ended } of decided.runs) {
      if (attempts !== known(name).attempts + (decided.started?.run === name ? 1 : 0)) fail(`${row}: counts the attempts wrong`);
      if (ended !== (phase.phase === 'ended' ? 'now' : null)) fail(`${row}: the wrong time of the end`);
    }
    checkStarted(decided, row, now, known);
    const cancels = attemptAfter?.phase === 'cancelling' && attempt.phase.phase !== 'cancelling';
    const messages = cancels ? [{ type: 'cancel', attempt: attempt.id, reason: attemptAfter.reason }] : [];
    if (decided.started) messages.push(offerOf(decided.started));
    if (!same(messages, decided.messages)) fail(`${row}: wrong messages`);

    // One run holds the queue, and the first one behind it takes over in the same commit.
    if (mine) {
      const successor = next && next.submission.id !== id ? next : null;
      const passes = holds(run.phase) && after.phase === 'ended';
      const holder = passes ? successor?.submission.id ?? null : queue.holder;
      if (decided.queue.holder !== holder) fail(`${row}: the wrong run holds the queue`);
      if (decided.runs.length !== (passes && successor ? 2 : 1)) fail(`${row}: writes the wrong runs`);
      if (passes && successor) {
        const { phase } = writes(successor.submission.id) ?? fail(`${row}: the next run does not take over`);
        const expected = now < deadline(successor) ? { phase: 'offered' } : { phase: 'waiting', until: now };
        if (!same(phase, expected)) fail(`${row}: the next run does not start in time`);
      }
    } else if (decided.runs.length) fail(`${row}: writes another run only`);

    // The run repeats what the attempt says.
    const awaited = after.phase === 'offered' ? 'offered' : { claimed: 'working', running: 'working' }[attemptAfter?.phase];
    if (attemptAfter?.phase === 'cancelling' && attemptAfter.executor && after.phase !== 'stopping') fail(`${row}: the work can go on`);
    if (awaited && after.phase !== awaited) fail(`${row}: the phase does not fit the attempt`);
    if (after.phase === 'stopping' && !attemptAfter.executor) fail(`${row}: nothing has to stop`);

    const isOver = awaits(run.phase) && (attemptAfter.phase === 'settled' || (cancels && !attemptAfter.executor));
    if (isOver) {
      const report = attemptAfter.settlement?.by === 'installation' ? attemptAfter.settlement.report : undefined;
      const { delays, failures } = run.submission.retry;
      const delay = delays[run.attempts - 1];
      const repeats = report?.retryable && (report.kind === 'declined' || (report.kind === 'failed' && failures))
        && delay !== undefined && now + delay < deadline(run);
      if (repeats) {
        const expected = delay === 0 ? { phase: 'offered' } : { phase: 'waiting', until: now + delay };
        if (!same(after, expected)) fail(`${row}: the retry does not wait for its delay`);
      } else {
        const reason = attemptAfter.reason ?? attemptAfter.settlement.reason ?? attemptAfter.settlement.cause ?? null;
        const conclusion = command.type === 'wake' ? { kind: 'expired' }
          : { completed: { kind: 'completed', result: report?.result }, failed: { kind: 'failed', reason: report?.reason },
            interrupted: { kind: 'failed', reason: 'interrupted' }, declined: { kind: 'declined', reason: report?.reason },
          }[report?.kind] ?? { kind: 'cancelled', reason };
        if (!same(after, { phase: 'ended', conclusion })) fail(`${row}: the run does not end as its attempt did`);
      }
    } else if (mine && !awaits(run.phase) && after.phase === 'ended') {
      const conclusion = command.type === 'wake' ? { kind: 'expired' } : { kind: 'cancelled', reason: command.reason ?? command.cause };
      if (!same(after.conclusion, conclusion)) fail(`${row}: the wrong conclusion`);
    }
    if (command.type === 'wake') {
      if (now >= deadline(run) !== (after.phase === 'ended')) fail(`${row}: a wake ends a run at its deadline`);
      if (after.phase !== 'ended' && after.phase !== 'offered') fail(`${row}: a wake starts nothing`);
    } else if (command.type === 'retire' && after.phase !== 'ended') fail(`${row}: a revoked installation still has a run`);
  };

  const texts = new Map(states.map(({ on, wake, ...state }, s) => [JSON.stringify(state), s]));
  const tables = states.map(({ on }, s) => {
    const answers = new Map();
    for (const { commands: indices, now: nows, ...decided } of on) {
      for (const c of indices) {
        for (const now of nows) {
          const key = `${now}/${c}`;
          if (!commands[c] || !times.includes(now) || answers.has(key)) fail(`run state ${s}: ${key} is unknown or decided twice`);
          answers.set(key, decided);
        }
      }
    }
    return answers;
  });

  let rows = 0;
  states.forEach((state, s) => {
    const { queue, run, attempt, next, wake } = state;
    const { phase } = run;
    const latest = `${run.submission.id}.${run.attempts}`;
    const isLate = attempt !== null && attempt.id !== latest;
    const isLost = attempt === null && awaits(phase);
    const due = { queued: deadline(run), offered: deadline(run), waiting: Math.min(phase.until, deadline(run)) }[phase.phase] ?? null;
    if (wake !== due) fail(`run state ${s}: wakes at ${wake}, not at ${due}`);
    if (holds(phase) !== (queue.holder === run.submission.id)) fail(`run state ${s}: the wrong run holds the queue`);
    if (next && next.phase.phase !== 'queued') fail(`run state ${s}: the next run is not queued`);

    const asked = commands.flatMap((command, c) => (isLate && command.type !== 'report' ? [] : [c]));
    const found = times.filter((now) => tables[s].has(`${now}/${asked[0]}`));
    if (!found.length || !same(found, times.slice(-found.length))) fail(`run state ${s} misses a time`);
    if (tables[s].size !== found.length * asked.length) fail(`run state ${s} does not decide every command`);
    for (const now of found) {
      for (const c of asked) {
        const command = commands[c];
        const decided = tables[s].get(`${now}/${c}`) ?? fail(`run state ${s} does not decide command ${c} at ${now}`);
        const row = `run state ${s}, command ${c} at ${now}`;
        rows += 1;
        const is = (decision, refusal) => decided.decision === decision && decided.refusal === refusal;
        const toAttempt = { cancel: { type: 'cancel', reason: command.reason }, retire: command, report: command.command,
          wake: { type: 'cancel', reason: 'expired' } }[command.type];
        const isEnded = phase.phase === 'ended';
        const wasCancelled = isEnded && phase.conclusion.kind === 'cancelled';

        let expected; // what this command does before it reaches an attempt
        if (command.type === 'wake' && (due === null || now < due)) expected = is('replay');
        else if (command.type === 'cancel' && (phase.phase === 'stopping' || wasCancelled)) expected = is('replay');
        else if (command.type === 'cancel' && isEnded) expected = is('refuse', 'Ended');
        else if (command.type === 'retire' && isEnded) expected = is('replay');
        else if ((command.type === 'report' && attempt === null) || isLost) expected = is('refuse', 'AttemptMissing');
        else if (command.type === 'report' || awaits(phase)) {
          const does = attemptDoes(named(attempt.phase), named(toAttempt));
          expected = is(does.decision, does.refusal);
          if (does.decision === 'commit' && !(decided.attempt && same(named(decided.attempt), does.next))) fail(`${row}: attempt.json has another state`);
        } else {
          expected = is('commit') && decided.attempt === null;
        }
        if (!expected) fail(`${row}: ${decided.refusal ?? decided.decision} is the wrong decision`);
        if (decided.decision !== 'commit') continue;
        if (isLate) fail(`${row}: a late report changes something`);
        checkCommit(state, command, now, decided, row);

        // Where the file has the new state, the same command writes nothing more.
        const written = decided.runs.find(({ id }) => id === run.submission.id);
        const { attempts, phase: newPhase, ended } = written ?? run;
        const after = texts.get(JSON.stringify({
          queue: decided.queue ?? queue,
          run: { ...run, attempts, phase: newPhase, ended: ended === 'now' ? now : ended },
          attempt: decided.started?.run === run.submission.id ? decided.started : attempt && { ...attempt, phase: decided.attempt ?? attempt.phase },
          next: decided.runs.length > 1 ? null : next,
        }));
        const again = tables[after]?.get(`${now}/${c}`);
        if (again?.decision === 'commit' && decided.started?.run !== run.submission.id) fail(`${row}: applying it twice writes twice`);
      }
    }
  });

  submissions.forEach(({ before, now, wait, ...decided }, s) => {
    const row = `submission ${s}`;
    const { id } = submission;
    if (BigInt(now) + BigInt(wait) > BigInt(maxTime)) {
      if (!same(decided, { decision: 'refuse', refusal: 'WaitTooLong' })) fail(`${row}: no store can record the deadline`);
      return;
    }
    const phase = before.holder ? { phase: 'queued' } : BigInt(wait) > 0n ? { phase: 'offered' } : { phase: 'waiting', until: now };
    const attempts = phase.phase === 'offered' ? 1 : 0;
    if (decided.decision !== 'commit' || decided.attempt !== null) fail(`${row}: the run is not taken`);
    if (!same(decided.queue, { holder: before.holder ?? id, last: before.last + 1 })) fail(`${row}: the wrong place in the queue`);
    if (!same(decided.runs, [{ id, attempts, phase, ended: null }])) fail(`${row}: the wrong run`);
    checkStarted(decided, row, 0, () => ({ id, submission, attempts: 0, submitted: 0 }));
    if (!same(decided.messages, decided.started ? [offerOf(decided.started)] : [])) fail(`${row}: wrong messages`);
  });
  forgets.forEach(({ ended, forgotten, now, keep, content, writes }, f) => {
    const may = ended !== null && forgotten === null && now >= ended + keep;
    if (writes !== (may ? content : null)) fail(`forget ${f}: the content goes at the wrong time`);
  });
  console.log(`ok: run.json, ${states.length} states, ${commands.length} commands, ${rows} rows, `
    + `${submissions.length} submissions, ${forgets.length} forgets`);
}

function checkDevice() {
  const file = read('device.json');
  const { maxWaitingApprovals, commands, states } = file;
  const nameOf = (value) => (typeof value === 'string' ? value : Object.keys(value)[0]);
  const FROM_HOST = ['offer', 'cancel', 'steer', 'host_decided', 'message_decided'];
  const LEAVES = ['send', 'ask_host', 'tell_host', 'refuse_steer'];
  const FAULTS = {
    key_unavailable: 'sealed_key_unavailable', open_failed: 'sealed_open_failed',
    content_mismatch: 'sealed_content_mac_mismatch', policy_mismatch: 'sealing_policy_mismatch',
  };
  const WORKING = ['claiming', 'starting', 'running'];
  const phaseOf = (state) => state?.phase.phase ?? 'unknown';
  const rank = (state) => {
    if (phaseOf(state) === 'ending') return state.phase.open === 'worker_and_answer' ? 5 : 6;
    return ['unknown', 'received', ...WORKING, 'ending', '', 'ended'].indexOf(phaseOf(state));
  };
  const isReported = ({ report, open }) => report.kind !== 'cancelled' || open !== 'worker_and_answer';
  const settle = ({ executor, report, sealed }) => ({ send: { settle: { executor, report, sealed } } });
  // The report, after the messages that the coordinator needs before it.
  const resend = ({ phase, said }) => {
    if (!isReported(phase) || phase.open === 'worker') return [];
    const { executor, report } = phase;
    const sends = [];
    if (executor && ['completed', 'failed'].includes(report.kind)) sends.push({ send: { claim: { executor } } });
    if (report.kind === 'completed') sends.push({ send: 'start' });
    if (said?.accepted === null && report.kind !== 'cancelled') sends.push({ send: { say: said.message } });
    return [...sends, settle(phase)];
  };

  // When an input that needs a running worker comes too early or too late.
  const notRunning = (phase) => ({ received: 'NotAdmitted', claiming: 'NotStarted', starting: 'NotStarted' }[phase] ?? 'ReportFixed');
  // Why the state does not take the input, or nothing when it does.
  const refusalOf = (state, name, value) => {
    const phase = phaseOf(state);
    const over = ['ending', 'ended'].includes(phase);
    if (phase === 'unknown') return name === 'offer' ? undefined : 'Unknown';
    const early = { received: 'NotAdmitted' }[phase];
    const { seals_input: sealsInput, seals_output: sealsOutput, said, phase: { approvals = [], runner } } = state;
    switch (name) {
      case 'offer': case 'cancel': case 'recover': return undefined;
      case 'steer':
        if (value.sealed !== sealsInput) return 'SteerSealing';
        if (phase !== 'running') return notRunning(phase);
        return runner.steer ? undefined : 'SteerUnsupported';
      case 'admitted': return over ? 'ReportFixed' : WORKING.includes(phase) ? 'AlreadyAdmitted' : undefined;
      case 'claim_accepted': return over ? 'ReportFixed' : early;
      case 'claim_refused': return over ? 'ReportFixed' : early ?? (phase === 'claiming' ? undefined : 'ClaimAccepted');
      case 'worker_started': return ['starting', 'running'].includes(phase) ? undefined : notRunning(phase);
      case 'fail': return over ? 'ReportFixed' : undefined;
      case 'unsealable': return sealsOutput ? (over ? 'ReportFixed' : undefined) : 'NotSealed';
      case 'unopenable':
        if (!sealsInput && !sealsOutput) return 'NotSealed';
        return over ? 'ReportFixed' : early ? undefined : 'AlreadyAdmitted';
      case 'completed':
        if (phase !== 'running') return notRunning(phase);
        return said && said.accepted !== true ? 'MessageOpen' : undefined;
      case 'say': return phase === 'running' ? (said ? 'AlreadySaid' : undefined) : notRunning(phase);
      case 'message_decided': return said && [null, said.message].includes(value.message) ? undefined : 'NotSaid';
      case 'worker_stopped': case 'stop_failed':
        if (over) return undefined;
        return ['starting', 'running'].includes(phase) ? 'NotStopping' : notRunning(phase);
      case 'report_answered': case 'report_too_early':
        return phase === 'ended' || (phase === 'ending' && isReported(state.phase)) ? undefined : 'NotReported';
      case 'approval_requested':
        if (phase !== 'running') return notRunning(phase);
        return approvals.length > maxWaitingApprovals && !approvals.includes(value) ? 'TooManyApprovals' : undefined;
      case 'host_decided':
        return phase !== 'running' ? notRunning(phase) : approvals[0] === value.approval ? undefined : 'NotWaiting';
      case 'device_decided':
        return phase !== 'running' ? notRunning(phase) : approvals.includes(value.approval) ? undefined : 'NotWaiting';
      default: return fail(`unknown input ${name}`);
    }
  };
  // Whether the state already has what the input brings, so that nothing changes.
  const covers = (state, name, value) => {
    const { said, phase: { phase, open, approvals } } = state ?? { phase: {} };
    if (name === 'message_decided') return said.accepted !== null;
    if (phase === 'ended') return true;
    if (phase === 'ending') return open === { worker_stopped: 'answer', report_answered: 'worker' }[name] || !['worker_stopped', 'report_answered'].includes(name);
    switch (name) {
      case 'offer': return state !== null;
      case 'steer': return true;
      case 'claim_accepted': return phase !== 'claiming';
      case 'worker_started': return phase !== 'starting';
      case 'approval_requested': return approvals.includes(value);
      case 'recover': return phase === 'received';
      default: return false;
    }
  };
  // The report that an input fixes.
  const reportOf = (phase, name, value) => {
    const failed = (reason, retryable) => ({ kind: phase === 'received' ? 'declined' : 'failed', reason, retryable });
    switch (name) {
      case 'fail': return failed(value.reason, value.retryable);
      case 'unsealable': return failed(FAULTS.key_unavailable, false);
      case 'unopenable': return failed(FAULTS[value], false);
      case 'claim_refused': return { kind: 'declined', reason: value.reason, retryable: false };
      case 'completed': return { kind: 'completed' };
      case 'cancel': return { kind: 'cancelled' };
      case 'recover': return { kind: 'interrupted' };
      default: return fail(`${name} does not end an execution`);
    }
  };

  const texts = new Map(states.map(({ state }, s) => [JSON.stringify(state), s]));
  const table = tableOf(file);
  let rows = 0;
  states.forEach(({ state }, s) => commands.forEach((command, c) => {
    const name = nameOf(command);
    const value = command[name];
    const decided = table[s][c];
    const { decision, refusal, effects } = decided;
    const row = `device state ${s}, command ${c}`;
    const need = (holds, message) => holds || fail(`${row}: ${message}`);
    const has = (effect) => effects.some((found) => nameOf(found) === effect);
    const all = (effect) => effects.filter((found) => nameOf(found) === effect).map((found) => found[effect]);
    const isCommit = decision === 'commit';
    const offer = state ?? (name === 'offer' ? value : {});
    const after = isCommit ? { ...offer, phase: decided.phase, said: decided.said ?? undefined } : state;
    const before = phaseOf(state);
    const started = ['starting', 'running'].includes(before);
    rows += 1;

    const why = refusalOf(state, name, value);
    const right = why ? 'refuse' : covers(state, name, value) ? 'keep' : 'commit';
    need(decision === right && refusal === why, `says ${refusal ?? decision}, not ${why ?? right}`);
    need(effects.filter((effect) => effect === 'persist').length === (isCommit ? 1 : 0), 'persists once and only a change');
    need(!isCommit || effects[0] === 'persist', 'an effect runs before the state is stored');
    need(!isCommit || !same([after.phase, after.said], [state?.phase, state?.said]), 'a change that changes nothing');
    need(rank(after) >= rank(state), 'the execution goes back');
    const acknowledged = effects.indexOf('acknowledge');
    need(effects.filter((effect) => effect === 'acknowledge').length === (FROM_HOST.includes(name) ? 1 : 0), 'wrong acknowledgement');
    need(acknowledged < 0 || !effects.slice(acknowledged).some((effect) => LEAVES.includes(nameOf(effect))), 'acknowledges before it sends');

    // The worker, its tools and its workspace.
    need(has('start_worker') === (before === 'claiming' && name === 'claim_accepted'), 'starts a worker at the wrong time');
    need(has('admit') === (after !== null && phaseOf(after) === 'received' && (isCommit || name === 'recover')), 'admits at the wrong time');
    need(has('revoke_tools') === (started && rank(after) > 4), 'revokes the tools at the wrong time');
    const running = started || (before === 'ending' && state.phase.open !== 'answer');
    const stops = (started && rank(after) > 4) || (running && before === 'ending' && ['recover', 'stop_failed'].includes(name));
    need(has('stop_worker') === stops && (!stops || last(effects) === 'stop_worker'), 'stops the worker at the wrong time');
    const isLeft = ['ended', 'ending'].includes(phaseOf(after)) && (phaseOf(after) === 'ended' || after.phase.open === 'answer');
    const releases = isLeft && ((isCommit && !['report_answered', 'message_decided'].includes(name)) || ['admitted', 'recover'].includes(name));
    need(has('release_workspace') === releases, 'releases the workspace at the wrong time');

    // The report is fixed once and sent unchanged.
    if (rank(state) >= 5) {
      need(same(after.phase.report, state.phase.report), 'the report changes');
      const { executor, sealed } = after.phase;
      need(phaseOf(after) === 'ended' || (executor === state.phase.executor && sealed === state.phase.sealed), 'the report changes');
      if (name === 'message_decided') need(same(after.phase, state.phase), 'a message changes the phase');
      else if (isCommit) {
        const open = state.phase.open !== 'worker_and_answer' ? undefined : { worker_stopped: 'answer', report_answered: 'worker' }[name];
        need(after.phase.open === open && (open !== undefined || phaseOf(after) === 'ended'), 'waits for the wrong thing');
      }
    } else if (rank(after) >= 5) {
      const { report, executor, open, sealed } = after.phase;
      const isCode = ['cancelled', 'interrupted'].includes(report.kind) || ['unopenable', 'unsealable'].includes(name);
      need(same(report, reportOf(before, name, value)), 'the wrong report');
      need(executor === (state.phase.runner?.executor ?? null), 'the wrong executor');
      need(open === (started ? 'worker_and_answer' : 'answer'), 'waits for the wrong thing');
      need(sealed === (state.seals_output && !isCode), 'content is not sealed, or a code is');
    } else if (isCommit) {
      const next = { offer: 'received', admitted: 'claiming', claim_accepted: 'starting', worker_started: 'running' }[name] ?? before;
      need(phaseOf(after) === next, 'the wrong phase');
      need(name !== 'admitted' || same(after.phase.runner, value), 'another runner');
      need(!state?.phase.runner || same(after.phase.runner, state.phase.runner), 'the runner changes');
    }

    // What the device sends, in order.
    let sends = [];
    if (after && rank(state) < 5 && rank(after) >= 5 && isReported(after.phase)) {
      const resaid = name === 'recover' && after.said?.accepted === null ? [{ send: { say: after.said.message } }] : [];
      sends = [...resaid, settle(after.phase)];
    } else if (name === 'worker_stopped' && isCommit && !isReported(state.phase)) sends = [settle(after.phase)];
    else if (['recover', 'report_too_early'].includes(name) && before === 'ending') sends = refusal ? [] : resend(state);
    else if (isCommit && name === 'admitted') sends = [{ send: { claim: { executor: value.executor } } }];
    else if (isCommit && name === 'worker_started') sends = [{ send: 'start' }];
    else if (isCommit && name === 'say') sends = [{ send: { say: value } }];
    need(same(effects.filter((effect) => nameOf(effect) === 'send'), sends), 'sends the wrong messages');

    // A steer reaches the runtime, or the coordinator hears why not.
    const steered = name === 'steer' && why === undefined;
    const cause = name !== 'steer' || steered || why === 'SteerSealing' ? [] : [why === 'SteerUnsupported' ? 'unsupported' : 'not_active'];
    need(has('steer') === steered && same(all('refuse_steer'), cause), 'a steer gets lost');

    // The one message of the agent.
    const said = name === 'say' && isCommit ? { message: value, accepted: null }
      : name === 'message_decided' && isCommit ? { message: state.said.message, accepted: value.accepted } : state?.said;
    need(same(after?.said, said), 'the message of the agent changes');
    need(same(all('message_decided'), name === 'message_decided' && isCommit ? [{ accepted: value.accepted }] : []), 'the runtime does not hear of the decision');

    // The Host sees one request at a time, and the runtime gets an answer to each.
    const waiting = state?.phase.approvals ?? [];
    let left = waiting;
    if (name === 'approval_requested' && why === undefined && !waiting.includes(value)) left = [...waiting, value];
    if (['host_decided', 'device_decided'].includes(name) && why === undefined) left = waiting.filter((id) => id !== value.approval);
    if (phaseOf(after) === 'running') need(same(after.phase.approvals, left), 'the wrong requests wait');
    const asks = phaseOf(after) === 'running' && left.length && left[0] !== waiting[0] ? [{ approval: left[0], sealed: state.seals_output }] : [];
    need(same(all('ask_host'), asks), 'the Host sees the wrong request');
    const answers = all('answer');
    if (name === 'approval_requested' && why !== undefined) {
      need(answers.length === 1 && answers[0].approval === value && answers[0].verdict.deny?.reason, 'a refused request gets no answer');
    } else {
      need(same(answers, left.length < waiting.length ? [value] : []), 'the wrong answer to a request');
    }
    const tells = name === 'device_decided' && why === undefined && waiting[0] === value.approval;
    need(same(all('tell_host'), tells ? [{ approval: value.approval, allowed: value.verdict === 'allow' }] : []), 'the Host does not hear of the decision');

    // Where the file has the new state, the same input changes nothing more.
    const again = isCommit && table[texts.get(JSON.stringify(after))]?.[c];
    need(!again || again.decision !== 'commit', 'applying it twice writes twice');
  }));
  console.log(`ok: device.json, ${states.length} states, ${commands.length} commands, ${rows} rows`);
}

checkRun(checkAttempt());
checkDevice();
