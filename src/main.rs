use dataforge::pipeline::{PipelineDSL, PipelineEngine};
use dataforge::schema::{EvolutionRule, SchemaBuilder};
use dataforge::store::{Record, StateStore};
use std::sync::Arc;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter("info")
        .init();

    tracing::info!("Starting DataForge v{}", dataforge::VERSION);

    // Initialize state store
    let state_store = Arc::new(StateStore::new());

    // Create and register a schema
    let user_schema = SchemaBuilder::new("user_events")
        .field("id", dataforge::schema::FieldType::String)
        .field("timestamp", dataforge::schema::FieldType::Timestamp)
        .field("event_type", dataforge::schema::FieldType::String)
        .nullable_field("user_id", dataforge::schema::FieldType::String)
        .build();

    tracing::info!("Created schema: {} v{}", user_schema.name, user_schema.version);

    // Evolve schema - add a field
    let registry = dataforge::schema::SchemaRegistry::new();
    registry.register(user_schema)?;

    let evolved = registry.evolve(
        "user_events",
        &[EvolutionRule::AddField {
            field: dataforge::schema::SchemaField::new(
                "properties",
                dataforge::schema::FieldType::Map(
                    Box::new(dataforge::schema::FieldType::String),
                    Box::new(dataforge::schema::FieldType::String),
                ),
            )
            .nullable(true),
            default_value: serde_json::Value::Null,
        }],
    )?;

    tracing::info!(
        "Evolved schema to v{} with {} fields",
        evolved.version,
        evolved.fields.len()
    );

    // Create pipeline
    let pipeline = PipelineDSL::new("event_processor")
        .filter_eq("event_type", serde_json::json!("page_view"))
        .select(vec!["id".to_string(), "timestamp".to_string(), "user_id".to_string()]);

    let engine = PipelineEngine::new(state_store.clone());

    // Process test records
    let test_records = vec![
        Record::new(
            "user_events",
            serde_json::json!({
                "id": "evt-001",
                "timestamp": "2024-01-15T10:30:00Z",
                "event_type": "page_view",
                "user_id": "user-123"
            }),
        ),
        Record::new(
            "user_events",
            serde_json::json!({
                "id": "evt-002",
                "timestamp": "2024-01-15T10:31:00Z",
                "event_type": "click",
                "user_id": "user-456"
            }),
        ),
        Record::new(
            "user_events",
            serde_json::json!({
                "id": "evt-003",
                "timestamp": "2024-01-15T10:32:00Z",
                "event_type": "page_view",
                "user_id": "user-789"
            }),
        ),
    ];

    let results = engine.execute_batch(&pipeline, test_records).await?;
    tracing::info!(
        "Pipeline processed {} records, {} passed filter",
        3,
        results.len()
    );

    // Demonstrate exactly-once processing
    let tx_id = state_store.begin_transaction("main");
    state_store.add_offset(
        tx_id,
        dataforge::store::OffsetRecord {
            topic: "user_events".into(),
            partition: 0,
            offset: 100,
            consumer_group: "dataforge-main".into(),
        },
    )?;
    state_store.commit_transaction(tx_id)?;
    tracing::info!("Committed transaction: {:?}", tx_id);

    // Print summary
    let stats = state_store.stats();
    tracing::info!("Store stats: {} committed transactions", stats.committed_transactions);

    tracing::info!("DataForge pipeline engine ready!");
    Ok(())
}
