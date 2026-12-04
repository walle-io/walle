//! `retention_never_deletes_needed_entries`: random appends, commits, joins, floor raises, trims
//! and reads against `MemoryLog`, checking after every step that retention kept everything a
//! group still needs and nothing it kept changed.

use std::time::Duration;

use proptest::prelude::*;
use walle_core::Change;
use walle_core::log::{ConsumerGroup, ConsumerLease, LogError, LogStore, Offset, WriterLease};
use walle_core::retention::{FloorRaise, LimitKind, LogRetention};
use walle_testkit::{MemoryLog, change};

const PARTITIONS: u32 = 2;

#[derive(Debug, Clone)]
enum Op {
    Append {
        partition: u32,
        n: u64,
    },
    /// Move group `group % groups` forward by `share` per mille of what it has not committed.
    Commit {
        group: usize,
        partition: u32,
        share: u64,
    },
    Join,
    /// Raise a floor to `share` per mille of the partition's end.
    RaiseFloor {
        group: usize,
        partition: u32,
        share: u64,
    },
    Trim {
        partition: u32,
        max_batches: u32,
    },
    Read {
        group: usize,
        partition: u32,
    },
}

fn op() -> impl Strategy<Value = Op> {
    let partition = 0..PARTITIONS;
    prop_oneof![
        3 => (partition.clone(), 1..200u64).prop_map(|(partition, n)| Op::Append { partition, n }),
        3 => (any::<usize>(), partition.clone(), 0..=1000u64)
            .prop_map(|(group, partition, share)| Op::Commit { group, partition, share }),
        1 => Just(Op::Join),
        1 => (any::<usize>(), partition.clone(), 0..=1000u64)
            .prop_map(|(group, partition, share)| Op::RaiseFloor { group, partition, share }),
        2 => (partition.clone(), prop_oneof![1..5u32, Just(u32::MAX)])
            .prop_map(|(partition, max_batches)| Op::Trim { partition, max_batches }),
        2 => (any::<usize>(), partition)
            .prop_map(|(group, partition)| Op::Read { group, partition }),
    ]
}

fn consumer() -> ConsumerLease {
    ConsumerLease {
        member: "m".into(),
        epoch: 1,
    }
}

/// What was appended to each partition, by offset, and the groups joined so far.
struct Model {
    appended: Vec<Vec<Change>>,
    groups: Vec<ConsumerGroup>,
    lsn: u64,
}

async fn run(ops: Vec<Op>) -> Result<(), TestCaseError> {
    let log = MemoryLog::new(PARTITIONS);
    let writer = WriterLease {
        writer: "reader:src".into(),
        epoch: 1,
    };
    let mut model = Model {
        appended: vec![Vec::new(); PARTITIONS as usize],
        groups: Vec::new(),
        lsn: 1,
    };
    for op in ops {
        match op {
            Op::Append { partition, n } => {
                let batch: Vec<Change> = (0..n)
                    .map(|i| change("src", model.lsn + i, (model.lsn + i) as i64))
                    .collect();
                model.lsn += n;
                log.append(&writer, partition, batch.clone()).await.unwrap();
                model.appended[partition as usize].extend(batch);
            }
            Op::Commit {
                group,
                partition,
                share,
            } => {
                let Some(g) = pick(&model.groups, group) else {
                    continue;
                };
                let end = log.end(partition).await.unwrap().0;
                let committed = log.committed(g, partition).await.unwrap().unwrap().0;
                let next = committed + (end - committed) * share / 1000;
                log.commit(g, &consumer(), partition, Offset(next))
                    .await
                    .unwrap();
            }
            Op::Join => {
                let g = ConsumerGroup(format!("g{}", model.groups.len()));
                for p in 0..PARTITIONS {
                    let joined = log.join(&g, &consumer(), p).await.unwrap();
                    let start = start(&log, p).await;
                    prop_assert_eq!(joined, start, "a fresh group joins at the log start");
                }
                model.groups.push(g);
            }
            Op::RaiseFloor {
                group,
                partition,
                share,
            } => {
                let Some(g) = pick(&model.groups, group) else {
                    continue;
                };
                let end = log.end(partition).await.unwrap().0;
                let raise = FloorRaise {
                    group: g.0.clone(),
                    partition,
                    to: Offset(end * share / 1000),
                    reason: LimitKind::Bytes,
                };
                log.raise_floors(&g.0, &[raise]).await.unwrap().unwrap();
            }
            Op::Trim {
                partition,
                max_batches,
            } => {
                let before = start(&log, partition).await;
                let physical = log.default_physical(partition).await;
                let trimmed = log
                    .trim(physical, Duration::ZERO, max_batches, None)
                    .await
                    .unwrap()
                    .unwrap();
                prop_assert_eq!(trimmed.start.0, before.0 + trimmed.entries);
                prop_assert!(trimmed.batches <= u64::from(max_batches));
            }
            Op::Read { group, partition } => {
                let Some(g) = pick(&model.groups, group) else {
                    continue;
                };
                let committed = log.committed(g, partition).await.unwrap().unwrap();
                let floor = log.floor(g, partition).await.unwrap().map(|f| f.offset);
                match log.read(partition, committed, 10).await {
                    Ok(entries) => {
                        for entry in entries {
                            prop_assert_eq!(
                                &entry.change,
                                &model.appended[partition as usize][entry.offset.0 as usize]
                            );
                        }
                    }
                    Err(LogError::Truncated { .. }) => {
                        prop_assert!(floor.is_some_and(|f| f > committed), "{:?}", floor)
                    }
                    Err(e) => return Err(TestCaseError::fail(format!("read failed: {e}"))),
                }
            }
        }
        check(&log, &model).await?;
    }
    Ok(())
}

fn pick(groups: &[ConsumerGroup], index: usize) -> Option<&ConsumerGroup> {
    (!groups.is_empty()).then(|| &groups[index % groups.len()])
}

/// The log start of the default namespace's `partition` (its shared range is empty).
async fn start(log: &MemoryLog, partition: u32) -> Offset {
    let physical = log.default_physical(partition).await;
    log.usage()
        .await
        .unwrap()
        .partitions
        .into_iter()
        .find(|p| p.physical == physical)
        .expect("listed")
        .start
}

/// The invariants, for every partition and group.
async fn check(log: &MemoryLog, model: &Model) -> Result<(), TestCaseError> {
    for p in 0..PARTITIONS {
        let start = start(log, p).await;
        let end = log.end(p).await.unwrap();
        let appended = &model.appended[p as usize];
        prop_assert_eq!(end.0, appended.len() as u64);
        let mut needed = end;
        for g in &model.groups {
            let committed = log.committed(g, p).await.unwrap().unwrap();
            let floor = log.floor(g, p).await.unwrap().map(|f| f.offset);
            needed = needed.min(committed.max(floor.unwrap_or(Offset(0))));
            // A read from a group's committed offset is truncated only if its floor is above it.
            match log.read(p, committed, 1).await {
                Err(LogError::Truncated { .. }) => prop_assert!(
                    floor.is_some_and(|f| f > committed),
                    "{} truncated at {:?} with floor {:?}",
                    g.0,
                    committed,
                    floor
                ),
                Err(e) => return Err(TestCaseError::fail(format!("read failed: {e}"))),
                Ok(_) => {}
            }
        }
        if model.groups.is_empty() {
            prop_assert_eq!(start, Offset(0), "no group, nothing trimmed");
        }
        prop_assert!(
            start <= needed,
            "start {:?} above needed {:?}",
            start,
            needed
        );
        // Everything at or above the start reads back as appended.
        let retained = log
            .read(p, start, (end.0 - start.0) as usize)
            .await
            .unwrap();
        prop_assert_eq!(retained.len() as u64, end.0 - start.0);
        for entry in retained {
            prop_assert_eq!(&entry.change, &appended[entry.offset.0 as usize]);
        }
    }
    Ok(())
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    #[test]
    fn retention_never_deletes_needed_entries(ops in prop::collection::vec(op(), 1..60)) {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        runtime.block_on(run(ops))?;
    }
}
