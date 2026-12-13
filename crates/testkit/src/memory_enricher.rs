use std::collections::{HashMap, VecDeque};
use std::sync::Mutex;

use async_trait::async_trait;
use walle_core::{EnrichError, Enricher};

/// In-memory [`Enricher`] for tests: per enrichment, a scripted map from key text to row; a
/// queue of errors the next lookups return, one per lookup; and a log of every call.
#[derive(Default)]
pub struct MemoryEnricher {
    rows: Mutex<HashMap<String, HashMap<String, serde_json::Value>>>,
    errors: Mutex<VecDeque<EnrichError>>,
    calls: Mutex<Vec<(String, Vec<String>)>>,
}

impl MemoryEnricher {
    pub fn new() -> Self {
        Self::default()
    }

    /// Enrichment `name` answers `key` with `row`.
    pub fn insert(&self, name: &str, key: &str, row: serde_json::Value) {
        self.rows
            .lock()
            .unwrap()
            .entry(name.to_owned())
            .or_default()
            .insert(key.to_owned(), row);
    }

    /// The next lookup (of any enrichment) fails with `error`; queued errors are returned in
    /// order, one per lookup.
    pub fn fail_next(&self, error: EnrichError) {
        self.errors.lock().unwrap().push_back(error);
    }

    /// Every lookup so far, in order: the enrichment's name and the keys asked for.
    pub fn calls(&self) -> Vec<(String, Vec<String>)> {
        self.calls.lock().unwrap().clone()
    }
}

#[async_trait]
impl Enricher for MemoryEnricher {
    async fn lookup(
        &self,
        name: &str,
        keys: &[String],
    ) -> Result<HashMap<String, serde_json::Value>, EnrichError> {
        self.calls
            .lock()
            .unwrap()
            .push((name.to_owned(), keys.to_vec()));
        if let Some(error) = self.errors.lock().unwrap().pop_front() {
            return Err(error);
        }
        let rows = self.rows.lock().unwrap();
        let Some(rows) = rows.get(name) else {
            return Ok(HashMap::new());
        };
        Ok(keys
            .iter()
            .filter_map(|k| rows.get(k).map(|row| (k.clone(), row.clone())))
            .collect())
    }
}
