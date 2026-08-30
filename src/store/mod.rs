use crate::error::{DataForgeError, Result};
use dashmap::DashMap;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use uuid::Uuid;

/// A record in the data forge pipeline
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Record {
    pub id: Uuid,
    pub topic: String,
    pub partition: i32,
    pub offset: i64,
    pub key: Option<String>,
    pub value: serde_json::Value,
    pub headers: Vec<Header>,
    pub timestamp: chrono::DateTime<chrono::Utc>,
    pub schema_version: Option<u32>,
}

/// Record header
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Header {
    pub key: String,
    pub value: Vec<u8>,
}

impl Header {
    pub fn new(key: impl Into<String>, value: Vec<u8>) -> Self {
        Self {
            key: key.into(),
            value,
        }
    }
}

impl Record {
    pub fn new(topic: impl Into<String>, value: serde_json::Value) -> Self {
        Self {
            id: Uuid::new_v4(),
            topic: topic.into(),
            partition: 0,
            offset: 0,
            key: None,
            value,
            headers: Vec::new(),
            timestamp: chrono::Utc::now(),
            schema_version: None,
        }
    }

    pub fn with_key(mut self, key: impl Into<String>) -> Self {
        self.key = Some(key.into());
        self
    }

    pub fn with_partition(mut self, partition: i32) -> Self {
        self.partition = partition;
        self
    }

    pub fn with_offset(mut self, offset: i64) -> Self {
        self.offset = offset;
        self
    }

    pub fn with_schema_version(mut self, version: u32) -> Self {
        self.schema_version = Some(version);
        self
    }

    pub fn with_header(mut self, key: impl Into<String>, value: Vec<u8>) -> Self {
        self.headers.push(Header::new(key, value));
        self
    }
}

/// Exactly-once transaction state
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum TransactionState {
    Pending,
    Committed,
    Aborted,
}

/// Transaction record for exactly-once processing
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Transaction {
    pub id: Uuid,
    pub producer_id: String,
    pub state: TransactionState,
    pub offsets: Vec<OffsetRecord>,
    pub created_at: chrono::DateTime<chrono::Utc>,
    pub updated_at: chrono::DateTime<chrono::Utc>,
}

/// Offset tracking for exactly-once
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OffsetRecord {
    pub topic: String,
    pub partition: i32,
    pub offset: i64,
    pub consumer_group: String,
}

/// In-memory state store for exactly-once processing
#[derive(Debug, Clone)]
pub struct StateStore {
    transactions: Arc<DashMap<Uuid, Transaction>>,
    committed_offsets: Arc<DashMap<String, i64>>,
    dedup_cache: Arc<DashMap<String, chrono::DateTime<chrono::Utc>>>,
    processed_ids: Arc<DashMap<Uuid, chrono::DateTime<chrono::Utc>>>,
}

impl Default for StateStore {
    fn default() -> Self {
        Self::new()
    }
}

impl StateStore {
    pub fn new() -> Self {
        Self {
            transactions: Arc::new(DashMap::new()),
            committed_offsets: Arc::new(DashMap::new()),
            dedup_cache: Arc::new(DashMap::new()),
            processed_ids: Arc::new(DashMap::new()),
        }
    }

    /// Begin a new transaction
    pub fn begin_transaction(&self, producer_id: impl Into<String>) -> Uuid {
        let id = Uuid::new_v4();
        let now = chrono::Utc::now();
        let tx = Transaction {
            id,
            producer_id: producer_id.into(),
            state: TransactionState::Pending,
            offsets: Vec::new(),
            created_at: now,
            updated_at: now,
        };
        self.transactions.insert(id, tx);
        id
    }

    /// Add offset to transaction
    pub fn add_offset(&self, tx_id: Uuid, record: OffsetRecord) -> Result<()> {
        let mut tx = self
            .transactions
            .get_mut(&tx_id)
            .ok_or_else(|| DataForgeError::ExactlyOnceViolation("Transaction not found".into()))?;

        if tx.state != TransactionState::Pending {
            return Err(DataForgeError::ExactlyOnceViolation(
                "Transaction not pending".into(),
            ));
        }

        tx.offsets.push(record);
        tx.updated_at = chrono::Utc::now();
        Ok(())
    }

    /// Commit a transaction
    pub fn commit_transaction(&self, tx_id: Uuid) -> Result<()> {
        let mut tx = self
            .transactions
            .get_mut(&tx_id)
            .ok_or_else(|| DataForgeError::ExactlyOnceViolation("Transaction not found".into()))?;

        if tx.state != TransactionState::Pending {
            return Err(DataForgeError::ExactlyOnceViolation(
                "Transaction not pending".into(),
            ));
        }

        // Commit all offsets
        for offset in &tx.offsets {
            let key = format!("{}:{}:{}", offset.topic, offset.partition, offset.consumer_group);
            self.committed_offsets.insert(key, offset.offset);
        }

        tx.state = TransactionState::Committed;
        tx.updated_at = chrono::Utc::now();
        Ok(())
    }

    /// Abort a transaction
    pub fn abort_transaction(&self, tx_id: Uuid) -> Result<()> {
        let mut tx = self
            .transactions
            .get_mut(&tx_id)
            .ok_or_else(|| DataForgeError::ExactlyOnceViolation("Transaction not found".into()))?;

        tx.state = TransactionState::Aborted;
        tx.updated_at = chrono::Utc::now();
        Ok(())
    }

    /// Get the last committed offset for a topic-partition-group
    pub fn get_committed_offset(
        &self,
        topic: &str,
        partition: i32,
        consumer_group: &str,
    ) -> Option<i64> {
        let key = format!("{}:{}:{}", topic, partition, consumer_group);
        self.committed_offsets.get(&key).map(|v| *v)
    }

    /// Check if a record has been processed (deduplication)
    pub fn is_processed(&self, record_id: &Uuid) -> bool {
        self.processed_ids.contains_key(record_id)
    }

    /// Mark a record as processed
    pub fn mark_processed(&self, record_id: Uuid) {
        self.processed_ids.insert(record_id, chrono::Utc::now());
    }

    /// Check dedup cache for a key
    pub fn check_dedup(&self, key: &str) -> bool {
        self.dedup_cache.contains_key(key)
    }

    /// Insert into dedup cache
    pub fn insert_dedup(&self, key: impl Into<String>) {
        self.dedup_cache.insert(key.into(), chrono::Utc::now());
    }

    /// Get transaction state
    pub fn get_transaction(&self, tx_id: Uuid) -> Option<Transaction> {
        self.transactions.get(&tx_id).map(|t| t.clone())
    }

    /// Clean up old processed IDs (retention)
    pub fn cleanup_processed(&self, retention: chrono::Duration) -> usize {
        let cutoff = chrono::Utc::now() - retention;
        let to_remove: Vec<Uuid> = self
            .processed_ids
            .iter()
            .filter(|entry| *entry.value() < cutoff)
            .map(|entry| *entry.key())
            .collect();

        let count = to_remove.len();
        for id in to_remove {
            self.processed_ids.remove(&id);
        }
        count
    }

    /// Get store statistics
    pub fn stats(&self) -> StoreStats {
        StoreStats {
            active_transactions: self
                .transactions
                .iter()
                .filter(|t| t.state == TransactionState::Pending)
                .count(),
            committed_transactions: self
                .transactions
                .iter()
                .filter(|t| t.state == TransactionState::Committed)
                .count(),
            aborted_transactions: self
                .transactions
                .iter()
                .filter(|t| t.state == TransactionState::Aborted)
                .count(),
            committed_offsets: self.committed_offsets.len(),
            dedup_entries: self.dedup_cache.len(),
            processed_records: self.processed_ids.len(),
        }
    }
}

/// Store statistics
#[derive(Debug, Clone, Serialize)]
pub struct StoreStats {
    pub active_transactions: usize,
    pub committed_transactions: usize,
    pub aborted_transactions: usize,
    pub committed_offsets: usize,
    pub dedup_entries: usize,
    pub processed_records: usize,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_record_creation() {
        let record = Record::new("test-topic", serde_json::json!({"key": "value"}))
            .with_key("test-key")
            .with_partition(0)
            .with_offset(42);

        assert_eq!(record.topic, "test-topic");
        assert_eq!(record.partition, 0);
        assert_eq!(record.offset, 42);
        assert_eq!(record.key, Some("test-key".into()));
    }

    #[test]
    fn test_transaction_lifecycle() {
        let store = StateStore::new();
        let tx_id = store.begin_transaction("test-producer");

        store
            .add_offset(
                tx_id,
                OffsetRecord {
                    topic: "test".into(),
                    partition: 0,
                    offset: 100,
                    consumer_group: "group1".into(),
                },
            )
            .unwrap();

        store.commit_transaction(tx_id).unwrap();

        let tx = store.get_transaction(tx_id).unwrap();
        assert_eq!(tx.state, TransactionState::Committed);

        let offset = store.get_committed_offset("test", 0, "group1");
        assert_eq!(offset, Some(100));
    }

    #[test]
    fn test_deduplication() {
        let store = StateStore::new();
        let id = Uuid::new_v4();

        assert!(!store.is_processed(&id));
        store.mark_processed(id);
        assert!(store.is_processed(&id));
    }

    #[test]
    fn test_dedup_cache() {
        let store = StateStore::new();
        assert!(!store.check_dedup("event-1"));
        store.insert_dedup("event-1");
        assert!(store.check_dedup("event-1"));
    }

    #[test]
    fn test_store_stats() {
        let store = StateStore::new();
        let tx_id = store.begin_transaction("p1");
        store.commit_transaction(tx_id).unwrap();

        let stats = store.stats();
        assert_eq!(stats.committed_transactions, 1);
        assert_eq!(stats.active_transactions, 0);
    }
}
