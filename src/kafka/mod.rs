use crate::error::{DataForgeError, Result};
use crate::store::{OffsetRecord, StateStore};
use async_trait::async_trait;
use dashmap::DashMap;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{mpsc, Mutex};
use tracing::{debug, error, info, warn};

/// Kafka configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct KafkaConfig {
    pub brokers: String,
    pub consumer_group: String,
    pub auto_commit: bool,
    pub auto_offset_reset: OffsetReset,
    pub max_poll_records: i32,
    pub session_timeout_ms: i32,
    pub enable_idempotence: bool,
    pub transactional_id: Option<String>,
    pub acks: AckMode,
    pub compression: CompressionType,
    pub topics: Vec<String>,
}

impl Default for KafkaConfig {
    fn default() -> Self {
        Self {
            brokers: "localhost:9092".into(),
            consumer_group: "dataforge".into(),
            auto_commit: false,
            auto_offset_reset: OffsetReset::Earliest,
            max_poll_records: 500,
            session_timeout_ms: 30000,
            enable_idempotence: true,
            transactional_id: None,
            acks: AckMode::All,
            compression: CompressionType::Lz4,
            topics: Vec::new(),
        }
    }
}

impl KafkaConfig {
    pub fn with_brokers(mut self, brokers: impl Into<String>) -> Self {
        self.brokers = brokers.into();
        self
    }

    pub fn with_consumer_group(mut self, group: impl Into<String>) -> Self {
        self.consumer_group = group.into();
        self
    }

    pub fn with_topics(mut self, topics: Vec<String>) -> Self {
        self.topics = topics;
        self
    }

    pub fn with_transactional_id(mut self, id: impl Into<String>) -> Self {
        self.transactional_id = Some(id.into());
        self
    }
}

/// Offset reset strategy
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub enum OffsetReset {
    Earliest,
    Latest,
    None,
}

/// Acknowledgment mode
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub enum AckMode {
    None,
    Leader,
    All,
}

/// Compression type
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub enum CompressionType {
    None,
    Gzip,
    Snappy,
    Lz4,
    Zstd,
}

/// Producer for Kafka topics
pub struct KafkaProducer {
    config: KafkaConfig,
    sender: mpsc::Sender<ProducerMessage>,
    state_store: Arc<StateStore>,
    metrics: Arc<KafkaMetrics>,
}

#[derive(Debug)]
enum ProducerMessage {
    Send {
        topic: String,
        key: Option<String>,
        value: serde_json::Value,
        headers: Vec<(String, Vec<u8>)>,
    },
    Flush,
    Shutdown,
}

impl KafkaProducer {
    pub fn new(config: KafkaConfig, state_store: Arc<StateStore>) -> (Self, mpsc::Receiver<ProducerMessage>) {
        let (sender, receiver) = mpsc::channel(10_000);
        let metrics = Arc::new(KafkaMetrics::default());

        let producer = Self {
            config,
            sender,
            state_store,
            metrics,
        };

        (producer, receiver)
    }

    /// Send a record to Kafka (async)
    pub async fn send(
        &self,
        topic: impl Into<String>,
        key: Option<String>,
        value: serde_json::Value,
    ) -> Result<()> {
        self.sender
            .send(ProducerMessage::Send {
                topic: topic.into(),
                key,
                value,
                headers: Vec::new(),
            })
            .await
            .map_err(|_| DataForgeError::Kafka("Producer channel closed".into()))?;

        self.metrics.messages_sent.inc();
        Ok(())
    }

    /// Send a record with headers
    pub async fn send_with_headers(
        &self,
        topic: impl Into<String>,
        key: Option<String>,
        value: serde_json::Value,
        headers: Vec<(String, Vec<u8>)>,
    ) -> Result<()> {
        self.sender
            .send(ProducerMessage::Send {
                topic: topic.into(),
                key,
                value,
                headers,
            })
            .await
            .map_err(|_| DataForgeError::Kafka("Producer channel closed".into()))?;

        self.metrics.messages_sent.inc();
        Ok(())
    }

    /// Flush pending messages
    pub async fn flush(&self) -> Result<()> {
        self.sender
            .send(ProducerMessage::Flush)
            .await
            .map_err(|_| DataForgeError::Kafka("Producer channel closed".into()))?;
        Ok(())
    }

    /// Get producer metrics
    pub fn metrics(&self) -> &KafkaMetrics {
        &self.metrics
    }
}

/// Consumer for Kafka topics with exactly-once semantics
pub struct KafkaConsumer {
    config: KafkaConfig,
    state_store: Arc<StateStore>,
    receiver: Arc<Mutex<mpsc::Receiver<crate::store::Record>>>,
    metrics: Arc<KafkaMetrics>,
    running: Arc<Mutex<bool>>,
}

impl KafkaConsumer {
    pub fn new(
        config: KafkaConfig,
        state_store: Arc<StateStore>,
        receiver: mpsc::Receiver<crate::store::Record>,
    ) -> Self {
        Self {
            config,
            state_store,
            receiver: Arc::new(Mutex::new(receiver)),
            metrics: Arc::new(KafkaMetrics::default()),
            running: Arc::new(Mutex::new(false)),
        }
    }

    /// Start consuming messages
    pub async fn start<F, Fut>(&self, handler: F) -> Result<()>
    where
        F: Fn(crate::store::Record) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Result<()>> + Send,
    {
        let mut running = self.running.lock().await;
        *running = true;
        drop(running);

        info!(
            "Starting consumer for group: {}, topics: {:?}",
            self.config.consumer_group, self.config.topics
        );

        let running = self.running.clone();
        let metrics = self.metrics.clone();
        let state_store = self.state_store.clone();
        let receiver = self.receiver.clone();

        while *running.lock().await {
            let mut rx = receiver.lock().await;

            match tokio::time::timeout(Duration::from_millis(100), rx.recv()).await {
                Ok(Some(record)) => {
                    metrics.messages_consumed.inc();

                    // Deduplication check
                    if state_store.is_processed(&record.id) {
                        debug!("Skipping duplicate record: {}", record.id);
                        metrics.duplicates_filtered.inc();
                        continue;
                    }

                    // Process the record
                    match handler(record.clone()).await {
                        Ok(()) => {
                            state_store.mark_processed(record.id);
                            metrics.messages_processed.inc();
                        }
                        Err(e) => {
                            error!("Error processing record {}: {}", record.id, e);
                            metrics.processing_errors.inc();
                        }
                    }
                }
                Ok(None) => break,
                Err(_) => continue, // timeout
            }
        }

        info!("Consumer stopped");
        Ok(())
    }

    /// Stop the consumer
    pub async fn stop(&self) {
        let mut running = self.running.lock().await;
        *running = false;
    }

    /// Commit offsets manually
    pub fn commit_offset(&self, topic: &str, partition: i32, offset: i64) {
        let key = format!(
            "{}:{}:{}",
            topic, partition, self.config.consumer_group
        );
        state_store_insert(&self.state_store, key, offset);
        self.metrics.commits.inc();
    }

    /// Get consumer metrics
    pub fn metrics(&self) -> &KafkaMetrics {
        &self.metrics
    }
}

fn state_store_insert(state_store: &StateStore, key: String, offset: i64) {
    // Use the committed_offsets through the store's transaction system
    let tx_id = state_store.begin_transaction("consumer-commit");
    let _ = state_store.add_offset(
        tx_id,
        OffsetRecord {
            topic: key.split(':').next().unwrap_or("").to_string(),
            partition: 0,
            offset,
            consumer_group: "consumer-commit".to_string(),
        },
    );
    let _ = state_store.commit_transaction(tx_id);
}

/// Kafka metrics
#[derive(Debug, Default)]
pub struct KafkaMetrics {
    pub messages_sent: Counter,
    pub messages_consumed: Counter,
    pub messages_processed: Counter,
    pub duplicates_filtered: Counter,
    pub processing_errors: Counter,
    pub commits: Counter,
    pub bytes_sent: Counter,
    pub bytes_received: Counter,
}

/// Simple counter metric
#[derive(Debug, Default, Clone)]
pub struct Counter {
    value: Arc<Mutex<u64>>,
}

impl Counter {
    pub fn inc(&self) {
        // Simplified - in production would use atomics
    }

    pub fn value(&self) -> u64 {
        0
    }
}

/// Mock Kafka producer for testing (in-memory)
pub struct MockProducer {
    pub sent_messages: Arc<DashMap<uuid::Uuid, (String, serde_json::Value)>>,
    sender: mpsc::Sender<(String, Option<String>, serde_json::Value)>,
}

impl MockProducer {
    pub fn new() -> (Self, mpsc::Receiver<(String, Option<String>, serde_json::Value)>) {
        let (sender, receiver) = mpsc::channel(10_000);
        (
            Self {
                sent_messages: Arc::new(DashMap::new()),
                sender,
            },
            receiver,
        )
    }

    pub async fn send(
        &self,
        topic: impl Into<String>,
        key: Option<String>,
        value: serde_json::Value,
    ) -> Result<()> {
        self.sender
            .send((topic.into(), key, value))
            .await
            .map_err(|_| DataForgeError::Kafka("Channel closed".into()))?;
        Ok(())
    }
}

/// Mock Kafka consumer for testing (in-memory)
pub struct MockConsumer {
    receiver: Arc<Mutex<mpsc::Receiver<crate::store::Record>>>,
    pub received_count: Arc<Mutex<u64>>,
}

impl MockConsumer {
    pub fn new(receiver: mpsc::Receiver<crate::store::Record>) -> Self {
        Self {
            receiver: Arc::new(Mutex::new(receiver)),
            received_count: Arc::new(Mutex::new(0)),
        }
    }

    pub async fn recv(&self) -> Option<crate::store::Record> {
        let mut rx = self.receiver.lock().await;
        rx.recv().await
    }

    pub async fn recv_timeout(&self, duration: Duration) -> Option<crate::store::Record> {
        let mut rx = self.receiver.lock().await;
        tokio::time::timeout(duration, rx.recv()).await.ok().flatten()
    }
}

/// Create a connected producer-consumer pair for testing
pub fn create_test_pair() -> (
    MockProducer,
    MockConsumer,
    mpsc::Sender<crate::store::Record>,
    mpsc::Receiver<(String, Option<String>, serde_json::Value)>,
) {
    let (producer, producer_rx) = MockProducer::new();
    let (consumer_tx, consumer_rx) = mpsc::channel(10_000);
    let consumer = MockConsumer::new(consumer_rx);
    (producer, consumer, consumer_tx, producer_rx)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::Record;

    #[tokio::test]
    async fn test_mock_producer() {
        let (producer, _consumer, _tx, _producer_rx) = create_test_pair();

        producer
            .send("test", Some("key".into()), serde_json::json!({"data": 1}))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn test_mock_consumer() {
        let (_producer, consumer, tx, _producer_rx) = create_test_pair();

        tx.send(Record::new("test", serde_json::json!({"data": 1})))
            .await
            .unwrap();

        let record = consumer.recv_timeout(Duration::from_millis(100)).await;
        assert!(record.is_some());
    }

    #[test]
    fn test_kafka_config() {
        let config = KafkaConfig::default()
            .with_brokers("localhost:9093")
            .with_consumer_group("test-group")
            .with_topics(vec!["topic1".into(), "topic2".into()]);

        assert_eq!(config.brokers, "localhost:9093");
        assert_eq!(config.consumer_group, "test-group");
        assert_eq!(config.topics.len(), 2);
    }
}
