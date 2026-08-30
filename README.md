# DataForge — Real-Time Data Pipeline Engine

**Production-grade stream processing with Kafka integration, schema registry, and exactly-once guarantees.**

[![Rust](https://img.shields.io/badge/rust-1.97+-orange.svg)](https://www.rust-lang.org)
[![Tests](https://img.shields.io/badge/tests-29%20passed-green.svg)]()
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

## Features

1. **Stream Processing Engine** — Kafka integration with mock producer/consumer for testing
2. **Schema Registry** — Versioned schemas with backward/forward/full compatibility evolution
3. **Pipeline DSL** — Declarative transformations: filter, map, select, rename, dedup, enrich, compute
4. **Monitoring Dashboard** — HTML-rendered metrics with alerting rules
5. **Exactly-Once Processing** — Transaction-based offset tracking with deduplication

## Architecture

```
src/
├── kafka/        # Kafka producer/consumer (mock + async trait impls)
├── pipeline/     # Pipeline DSL and execution engine
├── schema/       # Schema registry with evolution rules
├── store/        # In-memory state store with exactly-once transactions
├── monitoring/   # Dashboard metrics and alerting
├── error.rs      # Unified error types
├── lib.rs        # Public API
└── main.rs       # Demo application
```

## Quick Start

```bash
# Build
cargo build --release

# Run tests
cargo test

# Run demo
cargo run
```

## Pipeline DSL Example

```rust
let pipeline = PipelineDSL::new("event_processor")
    .filter_eq("event_type", serde_json::json!("page_view"))
    .select(vec!["id".to_string(), "timestamp".to_string()]);

let results = engine.execute_batch(&pipeline, records).await?;
```

## Schema Evolution

```rust
let evolved = registry.evolve("user_events", &[
    EvolutionRule::AddField {
        field: SchemaField::new("properties", FieldType::Map(...)).nullable(true),
        default_value: serde_json::Value::Null,
    },
])?;
```

## License

MIT
