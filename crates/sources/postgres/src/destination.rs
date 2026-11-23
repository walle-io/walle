//! The etl destination that appends replication events to walle's log.

use std::sync::{Arc, Mutex, PoisonError};

use etl::{
    data::TableRow,
    destination::{
        Destination, DestinationWriteStatus, DropTableForCopyResult, TableCopyBatchId,
        WriteEventsDurability, WriteEventsResult, WriteTableRowsResult,
    },
    error::{ErrorKind, EtlError, EtlResult},
    etl_error,
    event::Event,
    schema::ReplicatedTableSchema,
};
use walle_core::{SourceId, Txn, emit::Emitter, log::LogError};

use crate::convert::{ChangeContext, event_to_changes, txn_from_begin};

/// Converts each streamed batch into changes, emits them, and reports the batch `Durable` only
/// after the emit returned `Ok`, so etl never advances its slot past changes the log lacks.
#[derive(Clone)]
pub(crate) struct WalleDestination {
    source_id: SourceId,
    emitter: Arc<dyn Emitter>,
    /// The open transaction, from its `Begin` until its `Commit`. etl may split one transaction
    /// across several `write_events` calls.
    open_txn: Arc<Mutex<Option<Txn>>>,
}

impl WalleDestination {
    pub(crate) fn new(source_id: SourceId, emitter: Arc<dyn Emitter>) -> Self {
        Self {
            source_id,
            emitter,
            open_txn: Arc::new(Mutex::new(None)),
        }
    }

    /// Convert `events` in order, tracking transaction boundaries.
    fn convert(&self, events: &[Event]) -> Vec<walle_core::Change> {
        let mut open_txn = self.open_txn.lock().unwrap_or_else(PoisonError::into_inner);
        let mut changes = Vec::with_capacity(events.len());
        for event in events {
            match event {
                Event::Begin(begin) => *open_txn = Some(txn_from_begin(begin)),
                Event::Commit(_) => *open_txn = None,
                other => {
                    let ctx = ChangeContext {
                        source_id: self.source_id.clone(),
                        txn: open_txn.clone(),
                    };
                    changes.extend(event_to_changes(other, &ctx));
                }
            }
        }
        changes
    }
}

fn emit_error(err: LogError) -> EtlError {
    // A backend failure is transient (etl retries); fencing and the rest need intervention.
    let kind = match err {
        LogError::Backend(_) => ErrorKind::DestinationConnectionFailed,
        _ => ErrorKind::DestinationError,
    };
    etl_error!(kind, "Appending changes to the walle log failed", err)
}

impl Destination for WalleDestination {
    fn name() -> &'static str {
        "walle"
    }

    async fn drop_table_for_copy(
        &self,
        _replicated_table_schema: &ReplicatedTableSchema,
        async_result: DropTableForCopyResult<()>,
    ) -> EtlResult<()> {
        async_result.send(Ok(()));
        Ok(())
    }

    async fn write_table_rows(
        &self,
        _replicated_table_schema: &ReplicatedTableSchema,
        _batch_id: Option<TableCopyBatchId>,
        table_rows: Vec<TableRow>,
        async_result: WriteTableRowsResult,
    ) -> EtlResult<()> {
        // etl sends one empty write per table even when its copy is skipped; there is nothing to
        // persist for it.
        if table_rows.is_empty() {
            async_result.send(Ok(DestinationWriteStatus::Durable));
        } else {
            async_result.send(Err(etl_error!(
                ErrorKind::DestinationError,
                "initial copy is disabled"
            )));
        }
        Ok(())
    }

    async fn write_events(
        &self,
        events: Vec<Event>,
        _durability: WriteEventsDurability,
        async_result: WriteEventsResult,
    ) -> EtlResult<()> {
        // Every write is made durable before it is reported, so an empty `RequireDurable`
        // barrier has no outstanding work and completes immediately.
        let changes = self.convert(&events);
        let result = if changes.is_empty() {
            Ok(DestinationWriteStatus::Durable)
        } else {
            self.emitter
                .emit(changes)
                .await
                .map(|()| DestinationWriteStatus::Durable)
                .map_err(emit_error)
        };
        async_result.send(result);
        Ok(())
    }
}
