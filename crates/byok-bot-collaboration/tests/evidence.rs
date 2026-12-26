#![allow(clippy::unwrap_used)]

use byok_bot_collaboration::{BotId, ThreadId, TurnId, evidence::*, rules::*};
use byok_kernel::TenantId;

fn project() -> MemoryPartition {
    MemoryPartition {
        tenant: TenantId::new("tenant").unwrap(),
        bot_id: BotId::new("bot").unwrap(),
        scope: MemoryScope::project("repo").unwrap(),
    }
}

fn observation(id: &str, thread: &str, at: u64, text: &str) -> (Turn, MemoryEntryRef) {
    let id = TurnId::new(id).unwrap();
    let turn = Turn {
        id: id.clone(),
        thread: ThreadId::new(thread).unwrap(),
        root: id,
        ordinal: 1,
        authority: Authority::Owner,
        audience: Audience::DirectOwner,
        work_class: WorkClass::Required,
        source: Source::Owner {
            sender: "owner".into(),
            messages: vec![Message {
                id: "m".into(),
                text: text.into(),
                quoted: vec!["Use npm".into()],
                images: vec![],
                received_at: at,
            }],
        },
    };
    let partition = project();
    let start = text.find("Use pnpm").unwrap();
    let anchor = build_owner_anchor(
        partition.tenant.clone(),
        partition.bot_id.clone(),
        &turn,
        "m",
        start,
        start + 8,
    )
    .unwrap();
    (
        turn,
        MemoryEntryRef {
            partition,
            path: "notes/projects/repo/tool.md".into(),
            revision: "yes".into(),
            text: "Use pnpm".into(),
            anchor: Some(anchor),
            valid_from: None,
            valid_until: None,
        },
    )
}

fn candidate(rev: &str) -> ReviewCandidate {
    ReviewCandidate {
        kind: ReviewCandidateKind::PossibleConflict,
        entry_revisions: vec![rev.into()],
        reason: String::new(),
    }
}

fn minima(n: usize) -> Thresholds {
    Thresholds {
        messages: n,
        turns: n,
        threads: n,
        utc_days: n,
    }
}

#[test]
fn distinct_support_ranks_and_only_proposes_across_midnight() {
    let p = project();
    let candidates = [candidate("other"), candidate("yes")];
    let observations = [
        observation("a", "main", 86_399_999, "Use pnpm"),
        observation("b", "second", 86_400_000, "Use pnpm please"),
        observation("c", "third", 172_800_000, "Use pnpm"),
        observation("backfill", "main", 86_399_998, "Use pnpm please"),
        observation("d", "main", 86_399_999, "Use pnpm again"),
    ];
    let mut votes: Vec<_> = observations
        .iter()
        .map(|(turn, entry)| Evidence {
            turn,
            entry,
            source_partition: &p,
            affirmative: true,
        })
        .collect();
    let rank = |votes: &[Evidence<'_>]| rank_candidates(&p, &candidates, votes, minima(2));
    let one = rank(&votes[..1]);
    assert!(one[0].proposals.is_empty());
    let two = rank(&votes[..2]);
    assert!(two[0].dispersion > one[0].dispersion);
    assert_eq!(two, rank(&votes[..3]));
    assert_eq!(two, rank(&votes[..4]));
    assert_eq!(
        two[0].proposals,
        [PromotionProposal::AwaitingOwnerConfirmation {
            project: &p,
            revision: "yes",
            target: MemoryScope::Global
        }]
    );
    let all = rank(&votes);
    assert_eq!(all[0].candidate, &candidates[1]);
    assert_eq!(
        all[0].dispersion,
        Dispersion {
            messages: 3,
            turns: 3,
            threads: 2,
            utc_days: 2
        }
    );
    assert!(
        rank_candidates(&p, &candidates, &votes, minima(3))[0]
            .proposals
            .is_empty()
    );
    let replay = votes.iter().rev().copied().collect::<Vec<_>>();
    votes.extend(replay);
    assert_eq!(rank(&votes), all);
}

#[test]
fn claimed_owner_origin_cannot_replace_source_or_partition() {
    let p = project();
    let (turn, mut entry) = observation("a", "main", 0, "Use pnpm");
    let candidates = [candidate("yes")];
    let reject = |turn: &Turn, entry: &MemoryEntryRef, source_partition: &MemoryPartition| {
        let ranked = rank_candidates(
            &p,
            &candidates,
            &[Evidence {
                turn,
                entry,
                source_partition,
                affirmative: true,
            }],
            minima(0),
        );
        assert_eq!(ranked[0].dispersion, Dispersion::default());
        assert!(ranked[0].proposals.is_empty());
    };
    for other in [
        MemoryPartition {
            tenant: TenantId::new("other").unwrap(),
            ..p.clone()
        },
        MemoryPartition {
            bot_id: BotId::new("other").unwrap(),
            ..p.clone()
        },
        MemoryPartition {
            scope: MemoryScope::project("other").unwrap(),
            ..p.clone()
        },
    ] {
        reject(&turn, &entry, &other);
        reject(
            &turn,
            &MemoryEntryRef {
                partition: other,
                ..entry.clone()
            },
            &p,
        );
    }
    let mut quoted = entry.clone();
    quoted.anchor.as_mut().unwrap().verbatim_quote = "Use npm".into();
    reject(&turn, &quoted, &p);
    for source in [
        Source::Forward {
            quote: Quote {
                turn: turn.id.clone(),
                authority: Authority::Owner,
                said: Said::Reply {
                    bot: p.bot_id.clone(),
                    text: "Use pnpm".into(),
                },
            },
            note: None,
        },
        Source::Event {
            request: "Use pnpm".into(),
        },
        Source::Dream {
            request: "Use pnpm".into(),
        },
        Source::Bot {
            thread: turn.thread.clone(),
            turn: turn.id.clone(),
            request: "Use pnpm".into(),
        },
    ] {
        reject(
            &Turn {
                source,
                ..turn.clone()
            },
            &entry,
            &p,
        );
    }
    entry.anchor.as_mut().unwrap().recorded_at = 10;
    reject(&turn, &entry, &p);
}

#[test]
fn verified_substrings_do_not_override_context_or_authorize_global_writes() {
    let mut p = project();
    let (yes, mut entry) = observation("a", "main", 0, "Use pnpm");
    let candidates = [candidate("yes"), candidate("no"), candidate("withdraw")];
    for text in ["Never: Use pnpm", "I retract: Use pnpm", "BBS: Use pnpm"] {
        let (turn, mut other) = observation("b", "second", 86_400_000, text);
        for rev in ["yes", "no", "withdraw"] {
            other.revision = rev.into();
            let rows = rank_candidates(
                &p,
                &candidates,
                &[
                    Evidence {
                        turn: &yes,
                        entry: &entry,
                        source_partition: &p,
                        affirmative: true,
                    },
                    Evidence {
                        turn: &turn,
                        entry: &other,
                        source_partition: &p,
                        affirmative: false,
                    },
                ],
                minima(2),
            );
            assert_eq!(
                rows.iter()
                    .map(|r| r.dispersion.messages)
                    .collect::<Vec<_>>(),
                [1, 0, 0]
            );
            assert!(rows.iter().all(|r| r.proposals.is_empty()));
        }
    }
    for scope in [
        MemoryScope::Global,
        MemoryScope::ThreadLocal {
            thread_id: yes.thread.clone(),
        },
    ] {
        p.scope = scope;
        entry.partition = p.clone();
        let rows = rank_candidates(
            &p,
            &candidates,
            &[Evidence {
                turn: &yes,
                entry: &entry,
                source_partition: &p,
                affirmative: true,
            }],
            minima(1),
        );
        assert_eq!(rows[0].dispersion.messages, 1);
        assert!(rows[0].proposals.is_empty());
    }
}

#[test]
fn two_messages_in_one_turn_do_not_pool_conflicting_revisions() {
    let p = project();
    let (mut turn, first) = observation("a", "main", 1, "Use pnpm");
    let Source::Owner { messages, .. } = &mut turn.source else {
        unreachable!()
    };
    messages.push(Message {
        id: "next".into(),
        text: "Use pnpm here".into(),
        received_at: 2,
        ..messages[0].clone()
    });
    let mut second = first.clone();
    second.anchor =
        Some(build_owner_anchor(p.tenant.clone(), p.bot_id.clone(), &turn, "next", 0, 8).unwrap());
    let mut conflict = candidate("yes");
    conflict.entry_revisions.push("other".into());
    let candidates = [conflict];
    let rank = |entry: &MemoryEntryRef| {
        let vote = Evidence {
            turn: &turn,
            source_partition: &p,
            entry: &first,
            affirmative: true,
        };
        rank_candidates(
            &p,
            &candidates,
            &[vote, Evidence { entry, ..vote }],
            Thresholds {
                messages: 2,
                ..minima(1)
            },
        )
    };
    let together = rank(&second);
    assert_eq!(
        together[0].dispersion,
        Dispersion {
            messages: 2,
            turns: 1,
            threads: 1,
            utc_days: 1
        }
    );
    assert_eq!(together[0].proposals.len(), 1);
    second.revision = "other".into();
    let separate = rank(&second);
    assert_eq!(separate[0].dispersion.messages, 1);
    assert!(separate[0].proposals.is_empty());
}
