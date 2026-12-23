# Mutates a copy of attempt.rs, one branch at a time, and runs the staleness test on each.
import pathlib, shutil, subprocess, sys, tempfile, os
src = pathlib.Path.cwd()
tmp = pathlib.Path(tempfile.mkdtemp())
ws = tmp / 'ws'
shutil.copytree(src, ws, ignore=shutil.ignore_patterns('.git', 'target'))
f = ws / 'crates/byok-kernel/src/attempt.rs'
orig = f.read_text()
env = dict(os.environ, CARGO_TARGET_DIR=str(tmp / 'target'))
env.pop('BYOK_BLESS', None)

R = 'Decision::Replay'
M = []  # (name, function, old, new)
def m(name, fn, old, new): M.append((name, fn, old, new))

m('offer: no offer message', 'offer', '(attempt, vec![message])', '{ let _ = message; (attempt, Vec::new()) }')
m('decide: Retire goes to cancel', 'decide', 'self.retire(cause)', 'self.cancel(cause)')
m('claim: no installation check', 'claim', 'self.addressed_to(by)?;', 'let _ = by;')
m('claim: Offered commits Running', 'claim', 'Phase::Claimed { executor }))', 'Phase::Running { executor }))')
m('claim: any executor replays', 'claim', '*holder == executor', '{ let _ = (holder, &executor); true }')
m('claim: held always mismatches', 'claim', '*holder == executor', '{ let _ = holder; false }')
m('claim: Running forgets holder rule', 'claim', 'Ok(Decision::Replay)\n                } else {', 'if matches!(self.phase, Phase::Running { .. }) { Err(Refusal::AlreadySettled) } else { Ok(Decision::Replay) }\n                } else {')
m('claim: Cancelling reason', 'claim', 'Err(Refusal::Cancelled)', 'Err(Refusal::AlreadySettled)')
m('claim: Settled replays', 'claim', 'Err(Refusal::AlreadySettled)', 'Ok(Decision::Replay)')
m('start: no installation check', 'start', 'self.addressed_to(by)?;', 'let _ = by;')
m('start: Offered replays', 'start', 'Err(Refusal::NotClaimed)', 'Ok(Decision::Replay)')
m('start: Claimed stays Claimed', 'start', 'Phase::Running {\n                executor', 'Phase::Claimed {\n                executor')
m('start: Running refused', 'start', 'Ok(Decision::Replay)', 'Err(Refusal::NotStarted)')
m('start: Cancelling replays', 'start', 'Err(Refusal::Cancelled)', 'Ok(Decision::Replay)')
m('start: Settled replays', 'start', 'Err(Refusal::AlreadySettled)', 'Ok(Decision::Replay)')
m('settle: no installation check', 'settle', 'self.addressed_to(by)?;', 'let _ = by;')
pre = 'Report::Declined { .. } | Report::Cancelled | Report::Interrupted => {}\n                    Report::Completed { .. } | Report::Failed { .. } =>'
m('settle/Offered: Completed allowed', 'settle', pre, 'Report::Declined { .. } | Report::Cancelled | Report::Interrupted | Report::Completed { .. } => {}\n                    Report::Failed { .. } =>')
m('settle/Offered: Failed allowed', 'settle', pre, 'Report::Declined { .. } | Report::Cancelled | Report::Interrupted | Report::Failed { .. } => {}\n                    Report::Completed { .. } =>')
m('settle/Offered: Declined refused', 'settle', pre, 'Report::Cancelled | Report::Interrupted => {}\n                    Report::Declined { .. } | Report::Completed { .. } | Report::Failed { .. } =>')
m('settle/Offered: Cancelled refused', 'settle', pre, 'Report::Declined { .. } | Report::Interrupted => {}\n                    Report::Cancelled | Report::Completed { .. } | Report::Failed { .. } =>')
m('settle/Offered: Interrupted refused', 'settle', pre, 'Report::Declined { .. } | Report::Cancelled => {}\n                    Report::Interrupted | Report::Completed { .. } | Report::Failed { .. } =>')
m('settle/Offered: records echoed executor', 'settle', 'executor: None,\n                    report,', 'executor,\n                    report,')
def arm(start, old, new, name): M.append((name, 'settle>' + start, old, new))
C, U, K, D = 'Phase::Claimed { executor: holder } =>', 'Phase::Running { executor: holder } =>', 'Phase::Cancelling {\n                executor: holder', 'Phase::Settled { settlement } =>'
check = 'check_claim(Some(holder), executor.as_ref())?;'
arm(C, check, 'let _ = holder;', 'settle/Claimed: no claim check')
arm(C, 'Report::Completed { .. } => return Err(Refusal::NotStarted),', 'Report::Completed { .. } => {}', 'settle/Claimed: Completed allowed')
arm(C, 'Report::Declined { .. } => return Err(Refusal::AlreadyClaimed),', 'Report::Declined { .. } => {}', 'settle/Claimed: Declined allowed')
arm(C, 'Report::Failed { .. } | Report::Cancelled | Report::Interrupted => {}', 'Report::Failed { .. } => return Err(Refusal::NotStarted),\n                    Report::Cancelled | Report::Interrupted => {}', 'settle/Claimed: Failed refused')
arm(U, check, 'let _ = holder;', 'settle/Running: no claim check')
arm(U, 'matches!(report, Report::Declined { .. })', 'false', 'settle/Running: Declined allowed')
arm(U, 'Settlement::Installation { executor, report }', '{ let _ = executor; Settlement::Installation { executor: None, report } }', 'settle/Running: forgets executor')
arm(K, 'check_claim(holder.as_ref(), executor.as_ref())?;', '', 'settle/Cancelling: no claim check')
arm(K, 'late_report: Some(report),', 'late_report: { let _ = report; None },', 'settle/Cancelling: drops late report')
arm(K, 'executor: holder.clone(),', 'executor: executor.clone(),', 'settle/Cancelling: records echoed executor')
arm(K, 'reason: reason.clone(),', 'reason: { let _ = reason; "x".into() },', 'settle/Cancelling: loses Host reason')
arm(D, 'Settlement::Retired { .. } => return Err(Refusal::AlreadySettled),', 'Settlement::Retired { .. } => return Ok(Decision::Replay),', 'settle/Settled: Retired replays')
arm(D, 'recorded != Some(&report)', 'recorded.is_none()', 'settle/Settled: any report replays')
arm(D, 'recorded != Some(&report)', 'recorded.map(std::mem::discriminant) != Some(std::mem::discriminant(&report))', 'settle/Settled: compares only the report kind')
arm(D, 'check_claim(holder.as_ref(), executor.as_ref())?;', 'let _ = holder;', 'settle/Settled: no claim check')
arm(D, '(executor, late_report.as_ref())', '{ let _ = late_report; (executor, None) }', 'settle/Settled: forgets late report')
arm(D, 'return Ok(Decision::Replay);', 'return Err(Refusal::AlreadySettled);', 'settle/Settled: never replays')
m('cancel: Offered replays', 'cancel', 'Phase::Offered => None,', 'Phase::Offered => return Ok(Decision::Replay),')
m('cancel: forgets executor', 'cancel', 'Some(executor.clone()),', '{ let _ = executor; None },')
m('cancel: Cancelling refused', 'cancel', 'Phase::Cancelling { .. }\n            | Phase::Settled {', 'Phase::Cancelling { .. } => return Err(Refusal::Cancelled),\n            Phase::Settled {')
m('cancel: Host settled refused', 'cancel', 'settlement: Settlement::Host { .. },\n            } => return Ok(Decision::Replay),', 'settlement: Settlement::Host { .. },\n            } => return Err(Refusal::AlreadySettled),')
m('cancel: settled replays', 'cancel', 'Phase::Settled { .. } => return Err(Refusal::AlreadySettled),', 'Phase::Settled { .. } => return Ok(Decision::Replay),')
m('cancel: no message', 'cancel', 'messages: vec![Message::Cancel {', 'messages: Vec::new(), #[cfg(any())] messages: vec![Message::Cancel {')
m('cancel: fixed reason', 'cancel', 'next: self.with(Phase::Cancelling { executor, reason }),', 'next: self.with(Phase::Cancelling { executor, reason: { let _ = reason; "x".into() } }),')
m('retire: Offered replays', 'retire', 'Phase::Offered | Phase::Claimed', 'Phase::Offered => return Ok(Decision::Replay),\n            Phase::Claimed')
m('retire: Claimed replays', 'retire', 'Phase::Offered | Phase::Claimed { .. } | Phase::Running { .. } => {', 'Phase::Claimed { .. } => return Ok(Decision::Replay),\n            Phase::Offered | Phase::Running { .. } => {')
m('retire: Running replays', 'retire', 'Phase::Offered | Phase::Claimed { .. } | Phase::Running { .. } => {', 'Phase::Running { .. } => return Ok(Decision::Replay),\n            Phase::Offered | Phase::Claimed { .. } => {')
m('retire: fixed cause', 'retire', 'Settlement::Retired { cause }', 'Settlement::Retired { cause: { let _ = cause; "x".into() } }')
m('retire: Cancelling becomes Retired', 'retire', 'Phase::Cancelling { executor, reason } => Settlement::Host {\n                executor: executor.clone(),\n                reason: reason.clone(),\n                late_report: None,\n            },', 'Phase::Cancelling { .. } => Settlement::Retired { cause },')
m('retire: Settled refused', 'retire', 'return Ok(Decision::Replay),', 'return Err(Refusal::AlreadySettled),')
m('check_claim: always accepts', 'check_claim', 'holder.is_none() || holder == echoed', '{ let _ = (holder, echoed); true }')
m('check_claim: no pre-claim exception', 'check_claim', 'holder.is_none() || holder == echoed', 'holder == echoed')
m('check_claim: absent echo accepted', 'check_claim', 'holder.is_none() || holder == echoed', 'holder.is_none() || echoed.is_none() || holder == echoed')

only = sys.argv[1:]
missed = []
for name, where, old, new in M:
    fn, _, marker = where.partition('>')
    start = orig.index(f'fn {fn}(')
    end = orig.find('\n    fn ', start + 1) if fn != 'check_claim' else len(orig)
    if fn == 'offer': end = orig.index('pub fn id(')
    if fn == 'decide': end = orig.index('fn claim(')
    if marker: start = orig.index(marker, start)
    at = orig.index(old, start)
    assert end == -1 or at < end, (name, 'outside its function')
    f.write_text(orig[:at] + new + orig[at + len(old):])
    r = subprocess.run(['cargo', 'test', '-p', 'byok-kernel', '--test', 'rules', '--offline'], cwd=ws, env=env, capture_output=True, text=True)
    out = r.stdout + r.stderr
    if 'could not compile' in out:
        verdict = 'DOES NOT COMPILE'; print(out[-2500:])
    elif r.returncode == 0:
        verdict = 'MISSED'
    else:
        verdict = 'caught' if ('out of date' in out or 'on a cycle' in out) else 'failed otherwise'
        if verdict != 'caught': print(out[-1500:])
    if verdict != 'caught': missed.append(name)
    print(f'{verdict:8} {name}', flush=True)
print(f'{len(M)} mutants, {len(M) - len(missed)} caught; not caught: {missed}')
shutil.rmtree(tmp)
