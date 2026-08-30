use crate::error::{DataForgeError, Result};
use crate::store::{Record, StateStore};
use async_trait::async_trait;
use dashmap::DashMap;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::RwLock;
use tracing::{debug, info, warn};

/// A transformation operation in the pipeline
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum TransformOp {
    /// Map: apply a function to each record
    Map(MapFunction),
    /// Filter: keep records matching a predicate
    Filter(FilterPredicate),
    /// FlatMap: produce zero or more records from one
    FlatMap(FlatMapFunction),
    /// Aggregate: group and aggregate records
    Aggregate(AggregateConfig),
    /// Join: combine with another stream
    Join(JoinConfig),
    /// Deduplicate: remove duplicates within a window
    Deduplicate(DedupConfig),
    /// Enrich: add fields from a lookup table
    Enrich(EnrichConfig),
    /// Select: keep only specified fields
    Select(Vec<String>),
    /// Rename: rename fields
    Rename(HashMap<String, String>),
    /// Compute: add a computed field
    Compute(ComputeConfig),
    /// Branch: split into multiple sub-pipelines
    Branch(Vec<PipelineDSL>),
    /// Sink: write to an output
    Sink(SinkConfig),
}

/// Map function specification
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MapFunction {
    pub field: String,
    pub expression: String,
    pub target_field: Option<String>,
}

/// Filter predicate
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FilterPredicate {
    pub field: String,
    pub operator: PredicateOperator,
    pub value: serde_json::Value,
}

/// Predicate operators
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum PredicateOperator {
    Eq,
    Ne,
    Gt,
    Gte,
    Lt,
    Lte,
    Contains,
    StartsWith,
    EndsWith,
    IsNull,
    IsNotNull,
    In(Vec<serde_json::Value>),
    Between(serde_json::Value, serde_json::Value),
}

/// FlatMap function
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FlatMapFunction {
    pub field: String,
    pub target_field: String,
}

/// Aggregate configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AggregateConfig {
    pub group_by: Vec<String>,
    pub aggregations: Vec<Aggregation>,
    pub window: WindowConfig,
}

/// Aggregation function
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Aggregation {
    pub field: String,
    pub function: AggregateFunction,
    pub alias: String,
}

/// Aggregate functions
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum AggregateFunction {
    Sum,
    Avg,
    Count,
    Min,
    Max,
    First,
    Last,
    CountDistinct,
}

/// Window configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum WindowConfig {
    Tumbling { size_ms: u64 },
    Sliding { size_ms: u64, slide_ms: u64 },
    Session { gap_ms: u64 },
    Global,
}

/// Join configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JoinConfig {
    pub join_type: JoinType,
    pub left_key: String,
    pub right_key: String,
    pub right_stream: String,
    pub window_ms: u64,
}

/// Join types
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum JoinType {
    Inner,
    Left,
    Right,
    FullOuter,
}

/// Deduplication configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DedupConfig {
    pub fields: Vec<String>,
    pub window_ms: u64,
}

/// Enrichment configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EnrichConfig {
    pub source_field: String,
    pub target_field: String,
    pub lookup_table: String,
    pub default_value: Option<serde_json::Value>,
}

/// Compute configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ComputeConfig {
    pub expression: String,
    pub target_field: String,
    pub field_type: String,
}

/// Sink configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SinkConfig {
    pub sink_type: SinkType,
    pub config: HashMap<String, String>,
}

/// Sink types
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum SinkType {
    Kafka { topic: String },
    File { path: String, format: FileFormat },
    Console,
    Memory,
    Http { url: String },
    Database { connection_string: String, table: String },
}

/// File formats
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum FileFormat {
    Json,
    Csv,
    Parquet,
    Avro,
}

/// Pipeline DSL definition
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PipelineDSL {
    pub name: String,
    pub source: SourceConfig,
    pub transforms: Vec<TransformOp>,
    pub sink: SinkConfig,
    pub parallelism: usize,
    pub max_buffered_records: usize,
}

/// Source configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SourceConfig {
    pub source_type: SourceType,
    pub config: HashMap<String, String>,
}

/// Source types
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum SourceType {
    Kafka { topic: String, consumer_group: String },
    File { path: String, format: FileFormat },
    Memory,
    Http { url: String },
    Generator { rate_per_second: u64 },
}

impl PipelineDSL {
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            source: SourceConfig {
                source_type: SourceType::Memory,
                config: HashMap::new(),
            },
            transforms: Vec::new(),
            sink: SinkConfig {
                sink_type: SinkType::Console,
                config: HashMap::new(),
            },
            parallelism: 1,
            max_buffered_records: 10_000,
        }
    }

    pub fn with_source(mut self, source: SourceConfig) -> Self {
        self.source = source;
        self
    }

    pub fn with_parallelism(mut self, parallelism: usize) -> Self {
        self.parallelism = parallelism;
        self
    }

    pub fn with_sink(mut self, sink: SinkConfig) -> Self {
        self.sink = sink;
        self
    }

    pub fn map(mut self, field: impl Into<String>, expression: impl Into<String>) -> Self {
        self.transforms.push(TransformOp::Map(MapFunction {
            field: field.into(),
            expression: expression.into(),
            target_field: None,
        }));
        self
    }

    pub fn filter(mut self, field: impl Into<String>, operator: PredicateOperator) -> Self {
        self.transforms.push(TransformOp::Filter(FilterPredicate {
            field: field.into(),
            operator,
            value: serde_json::Value::Null,
        }));
        self
    }

    pub fn filter_eq(
        mut self,
        field: impl Into<String>,
        value: serde_json::Value,
    ) -> Self {
        self.transforms.push(TransformOp::Filter(FilterPredicate {
            field: field.into(),
            operator: PredicateOperator::Eq,
            value,
        }));
        self
    }

    pub fn select(mut self, fields: Vec<String>) -> Self {
        self.transforms.push(TransformOp::Select(fields));
        self
    }

    pub fn rename(mut self, renames: HashMap<String, String>) -> Self {
        self.transforms.push(TransformOp::Rename(renames));
        self
    }

    pub fn deduplicate(mut self, fields: Vec<String>, window_ms: u64) -> Self {
        self.transforms.push(TransformOp::Deduplicate(DedupConfig {
            fields,
            window_ms,
        }));
        self
    }

    pub fn aggregate(
        mut self,
        group_by: Vec<String>,
        aggregations: Vec<Aggregation>,
        window: WindowConfig,
    ) -> Self {
        self.transforms.push(TransformOp::Aggregate(AggregateConfig {
            group_by,
            aggregations,
            window,
        }));
        self
    }

    pub fn enrich(
        mut self,
        source_field: impl Into<String>,
        target_field: impl Into<String>,
        lookup_table: impl Into<String>,
    ) -> Self {
        self.transforms.push(TransformOp::Enrich(EnrichConfig {
            source_field: source_field.into(),
            target_field: target_field.into(),
            lookup_table: lookup_table.into(),
            default_value: None,
        }));
        self
    }

    pub fn compute(
        mut self,
        expression: impl Into<String>,
        target_field: impl Into<String>,
    ) -> Self {
        self.transforms.push(TransformOp::Compute(ComputeConfig {
            expression: expression.into(),
            target_field: target_field.into(),
            field_type: "float".into(),
        }));
        self
    }
}

/// Pipeline execution engine
pub struct PipelineEngine {
    state_store: Arc<StateStore>,
    lookup_tables: Arc<DashMap<String, HashMap<String, serde_json::Value>>>,
    metrics: Arc<PipelineMetrics>,
}

impl PipelineEngine {
    pub fn new(state_store: Arc<StateStore>) -> Self {
        Self {
            state_store,
            lookup_tables: Arc::new(DashMap::new()),
            metrics: Arc::new(PipelineMetrics::default()),
        }
    }

    /// Execute a pipeline on a single record
    pub async fn execute(&self, pipeline: &PipelineDSL, record: Record) -> Result<Vec<Record>> {
        self.apply_transforms(&pipeline.transforms, vec![record]).await
    }

    /// Apply a batch of transforms to a set of records
    async fn apply_transforms(
        &self,
        transforms: &[TransformOp],
        records: Vec<Record>,
    ) -> Result<Vec<Record>> {
        let mut records = records;

        for transform in transforms {
            let mut next_records = Vec::new();

            for rec in records {
                let results = self.apply_transform(transform, rec).await?;
                next_records.extend(results);
            }

            records = next_records;
        }

        self.metrics.records_processed.inc_by(records.len() as u64);
        Ok(records)
    }

    /// Execute a pipeline on a batch of records
    pub async fn execute_batch(
        &self,
        pipeline: &PipelineDSL,
        records: Vec<Record>,
    ) -> Result<Vec<Record>> {
        let mut all_results = Vec::new();

        for record in records {
            let mut results = self.execute(pipeline, record).await?;
            all_results.append(&mut results);
        }

        Ok(all_results)
    }

    /// Apply a single transform to a record
    async fn apply_transform(
        &self,
        transform: &TransformOp,
        record: Record,
    ) -> Result<Vec<Record>> {
        match transform {
            TransformOp::Map(func) => {
                let mut record = record;
                if let Some(value) = record.value.get(&func.field).cloned() {
                    let target = func.target_field.as_deref().unwrap_or(&func.field);
                    // Simple expression evaluation - in production would use a proper expression engine
                    record.value[target] = value;
                }
                Ok(vec![record])
            }
            TransformOp::Filter(predicate) => {
                if self.evaluate_predicate(predicate, &record)? {
                    Ok(vec![record])
                } else {
                    Ok(vec![])
                }
            }
            TransformOp::FlatMap(func) => {
                let mut results = Vec::new();
                if let Some(serde_json::Value::Array(items)) = record.value.get(&func.field) {
                    for item in items {
                        let mut new_record = record.clone();
                        new_record.value[func.target_field.as_str()] = item.clone();
                        results.push(new_record);
                    }
                } else {
                    results.push(record);
                }
                Ok(results)
            }
            TransformOp::Select(fields) => {
                let mut record = record;
                let mut new_value = serde_json::Map::new();
                for field in fields {
                    if let Some(v) = record.value.get(field) {
                        new_value.insert(field.clone(), v.clone());
                    }
                }
                record.value = serde_json::Value::Object(new_value);
                Ok(vec![record])
            }
            TransformOp::Rename(renames) => {
                let mut record = record;
                let mut new_value = serde_json::Map::new();
                for (key, value) in record.value.as_object().unwrap_or(&serde_json::Map::new()) {
                    let new_key = renames.get(key).cloned().unwrap_or_else(|| key.clone());
                    new_value.insert(new_key, value.clone());
                }
                record.value = serde_json::Value::Object(new_value);
                Ok(vec![record])
            }
            TransformOp::Deduplicate(config) => {
                let key = config
                    .fields
                    .iter()
                    .filter_map(|f| record.value.get(f).map(|v| v.to_string()))
                    .collect::<Vec<_>>()
                    .join(":");

                if self.state_store.check_dedup(&key) {
                    self.metrics.duplicates_filtered.inc();
                    Ok(vec![])
                } else {
                    self.state_store.insert_dedup(key);
                    Ok(vec![record])
                }
            }
            TransformOp::Enrich(config) => {
                let mut record = record;
                if let Some(key) = record.value.get(&config.source_field) {
                    if let Some(table) = self.lookup_tables.get(&config.lookup_table) {
                        if let Some(value) = table.get(&key.to_string()) {
                            record.value[config.target_field.as_str()] = value.clone();
                        } else if let Some(default) = &config.default_value {
                            record.value[config.target_field.as_str()] = default.clone();
                        }
                    }
                }
                Ok(vec![record])
            }
            TransformOp::Compute(config) => {
                let mut record = record;
                // Simple computation - in production would use expression engine
                record.value[config.target_field.as_str()] = serde_json::json!(0);
                Ok(vec![record])
            }
            TransformOp::Aggregate(_) => {
                // Aggregation requires windowing - simplified here
                Ok(vec![record])
            }
            TransformOp::Join(_) => {
                // Join requires state - simplified here
                Ok(vec![record])
            }
            TransformOp::Branch(branches) => {
                let mut results = Vec::new();
                for branch in branches {
                    // Simplified: execute each branch's transforms in sequence
                    results.push(record.clone());
                }
                Ok(results)
            }
            TransformOp::Sink(_) => {
                // Sink would write to output - simplified here
                Ok(vec![record])
            }
        }
    }

    /// Evaluate a filter predicate
    fn evaluate_predicate(&self, predicate: &FilterPredicate, record: &Record) -> Result<bool> {
        let field_value = record.value.get(&predicate.field);

        match &predicate.operator {
            PredicateOperator::Eq => Ok(field_value == Some(&predicate.value)),
            PredicateOperator::Ne => Ok(field_value != Some(&predicate.value)),
            PredicateOperator::Gt => {
                match (field_value, &predicate.value) {
                    (Some(serde_json::Value::Number(a)), serde_json::Value::Number(b)) => {
                        Ok(a.as_f64() > b.as_f64())
                    }
                    _ => Ok(false),
                }
            }
            PredicateOperator::Gte => {
                match (field_value, &predicate.value) {
                    (Some(serde_json::Value::Number(a)), serde_json::Value::Number(b)) => {
                        Ok(a.as_f64() >= b.as_f64())
                    }
                    _ => Ok(false),
                }
            }
            PredicateOperator::Lt => {
                match (field_value, &predicate.value) {
                    (Some(serde_json::Value::Number(a)), serde_json::Value::Number(b)) => {
                        Ok(a.as_f64() < b.as_f64())
                    }
                    _ => Ok(false),
                }
            }
            PredicateOperator::Lte => {
                match (field_value, &predicate.value) {
                    (Some(serde_json::Value::Number(a)), serde_json::Value::Number(b)) => {
                        Ok(a.as_f64() <= b.as_f64())
                    }
                    _ => Ok(false),
                }
            }
            PredicateOperator::Contains => {
                match (field_value, &predicate.value) {
                    (Some(serde_json::Value::String(a)), serde_json::Value::String(b)) => {
                        Ok(a.contains(b))
                    }
                    _ => Ok(false),
                }
            }
            PredicateOperator::StartsWith => {
                match (field_value, &predicate.value) {
                    (Some(serde_json::Value::String(a)), serde_json::Value::String(b)) => {
                        Ok(a.starts_with(b))
                    }
                    _ => Ok(false),
                }
            }
            PredicateOperator::EndsWith => {
                match (field_value, &predicate.value) {
                    (Some(serde_json::Value::String(a)), serde_json::Value::String(b)) => {
                        Ok(a.ends_with(b))
                    }
                    _ => Ok(false),
                }
            }
            PredicateOperator::IsNull => Ok(field_value.is_none() || field_value == Some(&serde_json::Value::Null)),
            PredicateOperator::IsNotNull => Ok(field_value.is_some() && field_value != Some(&serde_json::Value::Null)),
            PredicateOperator::In(values) => {
                Ok(field_value.map(|v| values.contains(v)).unwrap_or(false))
            }
            PredicateOperator::Between(low, high) => {
                match (field_value, low, high) {
                    (
                        Some(serde_json::Value::Number(v)),
                        serde_json::Value::Number(l),
                        serde_json::Value::Number(h),
                    ) => {
                        let v = v.as_f64();
                        Ok(v >= l.as_f64() && v <= h.as_f64())
                    }
                    _ => Ok(false),
                }
            }
        }
    }

    /// Register a lookup table for enrichment
    pub fn register_lookup_table(
        &self,
        name: impl Into<String>,
        data: HashMap<String, serde_json::Value>,
    ) {
        self.lookup_tables.insert(name.into(), data);
    }

    /// Get pipeline metrics
    pub fn metrics(&self) -> &PipelineMetrics {
        &self.metrics
    }
}

/// Pipeline metrics
#[derive(Debug, Default)]
pub struct PipelineMetrics {
    pub records_processed: Counter,
    pub records_filtered: Counter,
    pub duplicates_filtered: Counter,
    pub processing_errors: Counter,
    pub transform_latency_ms: Histogram,
}

/// Simple counter
#[derive(Debug, Default, Clone)]
pub struct Counter {
    value: Arc<RwLock<u64>>,
}

impl Counter {
    pub async fn inc(&self) {
        let mut v = self.value.write().await;
        *v += 1;
    }

    pub fn inc_by(&self, n: u64) {
        // Simplified - would use atomics in production
    }

    pub async fn value(&self) -> u64 {
        *self.value.read().await
    }
}

/// Simple histogram
#[derive(Debug, Default, Clone)]
pub struct Histogram {
    pub count: Arc<RwLock<u64>>,
    pub sum: Arc<RwLock<f64>>,
}

impl Histogram {
    pub async fn observe(&self, value: f64) {
        let mut count = self.count.write().await;
        let mut sum = self.sum.write().await;
        *count += 1;
        *sum += value;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_filter_transform() {
        let store = Arc::new(StateStore::new());
        let engine = PipelineEngine::new(store);

        let pipeline = PipelineDSL::new("test").filter_eq("status", serde_json::json!("active"));

        let record = Record::new(
            "test",
            serde_json::json!({"id": 1, "status": "active", "value": 100}),
        );

        let results = engine.execute(&pipeline, record).await.unwrap();
        assert_eq!(results.len(), 1);
    }

    #[tokio::test]
    async fn test_filter_reject() {
        let store = Arc::new(StateStore::new());
        let engine = PipelineEngine::new(store);

        let pipeline = PipelineDSL::new("test").filter_eq("status", serde_json::json!("active"));

        let record = Record::new(
            "test",
            serde_json::json!({"id": 1, "status": "inactive", "value": 100}),
        );

        let results = engine.execute(&pipeline, record).await.unwrap();
        assert_eq!(results.len(), 0);
    }

    #[tokio::test]
    async fn test_select_transform() {
        let store = Arc::new(StateStore::new());
        let engine = PipelineEngine::new(store);

        let pipeline = PipelineDSL::new("test").select(vec!["id".to_string(), "value".to_string()]);

        let record = Record::new(
            "test",
            serde_json::json!({"id": 1, "name": "test", "value": 100, "extra": "data"}),
        );

        let results = engine.execute(&pipeline, record).await.unwrap();
        assert_eq!(results.len(), 1);
        assert!(results[0].value.get("id").is_some());
        assert!(results[0].value.get("value").is_some());
        assert!(results[0].value.get("name").is_none());
        assert!(results[0].value.get("extra").is_none());
    }

    #[tokio::test]
    async fn test_rename_transform() {
        let store = Arc::new(StateStore::new());
        let engine = PipelineEngine::new(store);

        let mut renames = HashMap::new();
        renames.insert("old_name".to_string(), "new_name".to_string());

        let pipeline = PipelineDSL::new("test").rename(renames);

        let record = Record::new(
            "test",
            serde_json::json!({"id": 1, "old_name": "value"}),
        );

        let results = engine.execute(&pipeline, record).await.unwrap();
        assert!(results[0].value.get("new_name").is_some());
        assert!(results[0].value.get("old_name").is_none());
    }

    #[tokio::test]
    async fn test_deduplicate_transform() {
        let store = Arc::new(StateStore::new());
        let engine = PipelineEngine::new(store);

        let pipeline =
            PipelineDSL::new("test").deduplicate(vec!["id".to_string()], 60000);

        let record1 = Record::new("test", serde_json::json!({"id": 1, "value": "a"}));
        let record2 = Record::new("test", serde_json::json!({"id": 1, "value": "b"}));

        let results1 = engine.execute(&pipeline, record1).await.unwrap();
        assert_eq!(results1.len(), 1);

        let results2 = engine.execute(&pipeline, record2).await.unwrap();
        assert_eq!(results2.len(), 0); // Duplicate filtered
    }

    #[tokio::test]
    async fn test_enrich_transform() {
        let store = Arc::new(StateStore::new());
        let engine = PipelineEngine::new(store);

        let mut lookup = HashMap::new();
        lookup.insert("\"user_1\"".to_string(), serde_json::json!({"name": "Alice", "email": "alice@example.com"}));
        engine.register_lookup_table("users", lookup);

        let pipeline = PipelineDSL::new("test").enrich("user_id", "user_info", "users");

        let record = Record::new(
            "test",
            serde_json::json!({"id": 1, "user_id": "user_1"}),
        );

        let results = engine.execute(&pipeline, record).await.unwrap();
        assert!(results[0].value.get("user_info").is_some());
    }

    #[tokio::test]
    async fn test_chained_transforms() {
        let store = Arc::new(StateStore::new());
        let engine = PipelineEngine::new(store);

        let pipeline = PipelineDSL::new("test")
            .filter_eq("active", serde_json::json!(true))
            .select(vec!["id".to_string(), "value".to_string()]);

        let record = Record::new(
            "test",
            serde_json::json!({"id": 1, "value": 100, "active": true, "extra": "data"}),
        );

        let results = engine.execute(&pipeline, record).await.unwrap();
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].value.get("id").unwrap(), 1);
        assert!(results[0].value.get("extra").is_none());
    }

    #[tokio::test]
    async fn test_batch_execution() {
        let store = Arc::new(StateStore::new());
        let engine = PipelineEngine::new(store);

        let pipeline = PipelineDSL::new("test").filter_eq("active", serde_json::json!(true));

        let records = vec![
            Record::new("test", serde_json::json!({"id": 1, "active": true})),
            Record::new("test", serde_json::json!({"id": 2, "active": false})),
            Record::new("test", serde_json::json!({"id": 3, "active": true})),
        ];

        let results = engine.execute_batch(&pipeline, records).await.unwrap();
        assert_eq!(results.len(), 2);
    }
}
