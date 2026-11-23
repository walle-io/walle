use std::sync::Arc;

use walle_core::emit::{Emitter, LogEmitter};
use walle_core::log::{LogError, LogStore, Offset, WriterLease};
use walle_core::partition_for;
use walle_testkit::{MemoryLog, change};

fn lease(epoch: u64) -> WriterLease {
    WriterLease {
        writer: "reader:src".into(),
        epoch,
    }
}

#[tokio::test]
async fn emit_routes_by_group_key() {
    let log = Arc::new(MemoryLog::new(4));
    let emitter: Arc<dyn Emitter> = Arc::new(LogEmitter::new(log.clone(), lease(1)));
    let batch: Vec<_> = (0..20u64)
        .map(|i| change("src", i, (i % 5) as i64))
        .collect();
    emitter.emit(batch.clone()).await.unwrap();

    let mut seen = 0;
    for p in 0..4 {
        let entries = log.read(p, Offset(0), 100).await.unwrap();
        seen += entries.len();
        for e in &entries {
            assert_eq!(partition_for(&e.change.group_key(), 4), p);
        }
        // Per-key order preserved: positions for each key strictly increase.
        for key in 0..5 {
            let positions: Vec<_> = entries
                .iter()
                .filter(|e| e.change.key == change("src", 0, key).key)
                .map(|e| e.change.position.clone())
                .collect();
            assert!(
                positions.windows(2).all(|w| w[0] < w[1]),
                "key {key} out of order"
            );
        }
    }
    assert_eq!(seen, batch.len());
}

#[tokio::test]
async fn emit_fenced_propagates() {
    let log = Arc::new(MemoryLog::new(1));
    log.append(&lease(5), 0, vec![change("src", 1, 1)])
        .await
        .unwrap();
    let emitter: Arc<dyn Emitter> = Arc::new(LogEmitter::new(log.clone(), lease(4)));
    assert!(matches!(
        emitter.emit(vec![change("src", 2, 1)]).await,
        Err(LogError::Fenced {
            epoch: 4,
            current: 5,
            ..
        })
    ));
}

#[tokio::test]
async fn emit_empty_is_ok() {
    let log = Arc::new(MemoryLog::new(3));
    let emitter: Arc<dyn Emitter> = Arc::new(LogEmitter::new(log.clone(), lease(1)));
    emitter.emit(vec![]).await.unwrap();
    for p in 0..3 {
        let next = log.append(&lease(1), p, vec![]).await.unwrap();
        assert_eq!(next.start, Offset(0), "partition {p} consumed offsets");
    }
}
