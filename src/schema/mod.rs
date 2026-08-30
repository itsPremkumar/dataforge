use crate::error::{DataForgeError, Result};
use indexmap::IndexMap;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;
use uuid::Uuid;

/// Schema field types supported by DataForge
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub enum FieldType {
    Null,
    Boolean,
    Int8,
    Int16,
    Int32,
    Int64,
    UInt8,
    UInt16,
    UInt32,
    UInt64,
    Float32,
    Float64,
    String,
    Binary,
    Timestamp,
    List(Box<FieldType>),
    Map(Box<FieldType>, Box<FieldType>),
    Struct(Vec<SchemaField>),
}

/// A single field in a schema
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct SchemaField {
    pub name: String,
    pub field_type: FieldType,
    pub nullable: bool,
    pub default_value: Option<serde_json::Value>,
}

impl SchemaField {
    pub fn new(name: impl Into<String>, field_type: FieldType) -> Self {
        Self {
            name: name.into(),
            field_type,
            nullable: false,
            default_value: None,
        }
    }

    pub fn nullable(mut self, nullable: bool) -> Self {
        self.nullable = nullable;
        self
    }

    pub fn default_value(mut self, value: serde_json::Value) -> Self {
        self.default_value = Some(value);
        self
    }
}

/// Schema compatibility modes for evolution
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq)]
pub enum CompatibilityMode {
    /// New schema can read data written with old schema
    Backward,
    /// Old schema can read data written with new schema
    Forward,
    /// Both backward and forward compatible
    Full,
    /// No compatibility checks
    None,
}

/// A versioned schema definition
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Schema {
    pub id: Uuid,
    pub name: String,
    pub version: u32,
    pub fields: Vec<SchemaField>,
    pub compatibility: CompatibilityMode,
    pub created_at: chrono::DateTime<chrono::Utc>,
    pub metadata: HashMap<String, String>,
}

impl Schema {
    pub fn new(name: impl Into<String>, fields: Vec<SchemaField>) -> Self {
        Self {
            id: Uuid::new_v4(),
            name: name.into(),
            version: 1,
            fields,
            compatibility: CompatibilityMode::Backward,
            created_at: chrono::Utc::now(),
            metadata: HashMap::new(),
        }
    }

    pub fn with_compatibility(mut self, mode: CompatibilityMode) -> Self {
        self.compatibility = mode;
        self
    }

    pub fn with_metadata(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.metadata.insert(key.into(), value.into());
        self
    }

    /// Get field by name
    pub fn field(&self, name: &str) -> Option<&SchemaField> {
        self.fields.iter().find(|f| f.name == name)
    }

    /// Get field index by name
    pub fn field_index(&self, name: &str) -> Option<usize> {
        self.fields.iter().position(|f| f.name == name)
    }
}

/// Schema evolution rule
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum EvolutionRule {
    AddField {
        field: SchemaField,
        default_value: serde_json::Value,
    },
    RemoveField {
        name: String,
    },
    RenameField {
        old_name: String,
        new_name: String,
    },
    ChangeType {
        name: String,
        new_type: FieldType,
    },
    MakeNullable {
        name: String,
    },
    MakeRequired {
        name: String,
    },
}

/// Schema registry with evolution support
#[derive(Debug, Clone)]
pub struct SchemaRegistry {
    schemas: Arc<dashmap::DashMap<String, Vec<Schema>>>,
    compatibility_checks: Arc<dashmap::DashMap<String, CompatibilityMode>>,
}

impl Default for SchemaRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl SchemaRegistry {
    pub fn new() -> Self {
        Self {
            schemas: Arc::new(dashmap::DashMap::new()),
            compatibility_checks: Arc::new(dashmap::DashMap::new()),
        }
    }

    /// Register a new schema version
    pub fn register(&self, schema: Schema) -> Result<()> {
        let mut versions = self
            .schemas
            .entry(schema.name.clone())
            .or_insert_with(Vec::new);

        if versions.iter().any(|s| s.version == schema.version) {
            return Err(DataForgeError::Schema(format!(
                "Schema {} version {} already exists",
                schema.name, schema.version
            )));
        }

        // Check compatibility with previous version
        if let Some(prev) = versions.last() {
            self.check_compatibility(prev, &schema)?;
        }

        versions.push(schema);
        versions.sort_by_key(|s| s.version);
        Ok(())
    }

    /// Get latest schema version
    pub fn get_latest(&self, name: &str) -> Option<Schema> {
        self.schemas
            .get(name)
            .and_then(|versions| versions.last().cloned())
    }

    /// Get specific schema version
    pub fn get_version(&self, name: &str, version: u32) -> Option<Schema> {
        self.schemas.get(name).and_then(|versions| {
            versions
                .iter()
                .find(|s| s.version == version)
                .cloned()
        })
    }

    /// Get all versions of a schema
    pub fn get_all_versions(&self, name: &str) -> Vec<Schema> {
        self.schemas
            .get(name)
            .map(|v| v.clone())
            .unwrap_or_default()
    }

    /// Evolve a schema by applying rules
    pub fn evolve(&self, name: &str, rules: &[EvolutionRule]) -> Result<Schema> {
        let latest = self
            .get_latest(name)
            .ok_or_else(|| DataForgeError::Schema(format!("Schema {} not found", name)))?;

        let mut new_fields = latest.fields.clone();
        let new_version = latest.version + 1;

        for rule in rules {
            match rule {
                EvolutionRule::AddField {
                    field,
                    default_value,
                } => {
                    if new_fields.iter().any(|f| f.name == field.name) {
                        return Err(DataForgeError::Schema(format!(
                            "Field {} already exists",
                            field.name
                        )));
                    }
                    let mut field = field.clone();
                    field.default_value = Some(default_value.clone());
                    new_fields.push(field);
                }
                EvolutionRule::RemoveField { name } => {
                    let idx = new_fields
                        .iter()
                        .position(|f| f.name == *name)
                        .ok_or_else(|| {
                            DataForgeError::Schema(format!("Field {} not found", name))
                        })?;
                    if !new_fields[idx].nullable {
                        return Err(DataForgeError::Schema(format!(
                            "Cannot remove non-nullable field {}",
                            name
                        )));
                    }
                    new_fields.remove(idx);
                }
                EvolutionRule::RenameField { old_name, new_name } => {
                    let field = new_fields
                        .iter_mut()
                        .find(|f| f.name == *old_name)
                        .ok_or_else(|| {
                            DataForgeError::Schema(format!("Field {} not found", old_name))
                        })?;
                    field.name = new_name.clone();
                }
                EvolutionRule::ChangeType { name, new_type } => {
                    let field = new_fields
                        .iter_mut()
                        .find(|f| f.name == *name)
                        .ok_or_else(|| {
                            DataForgeError::Schema(format!("Field {} not found", name))
                        })?;
                    field.field_type = new_type.clone();
                }
                EvolutionRule::MakeNullable { name } => {
                    let field = new_fields
                        .iter_mut()
                        .find(|f| f.name == *name)
                        .ok_or_else(|| {
                            DataForgeError::Schema(format!("Field {} not found", name))
                        })?;
                    field.nullable = true;
                }
                EvolutionRule::MakeRequired { name } => {
                    let field = new_fields
                        .iter_mut()
                        .find(|f| f.name == *name)
                        .ok_or_else(|| {
                            DataForgeError::Schema(format!("Field {} not found", name))
                        })?;
                    field.nullable = false;
                }
            }
        }

        let new_schema = Schema {
            id: Uuid::new_v4(),
            name: name.to_string(),
            version: new_version,
            fields: new_fields,
            compatibility: latest.compatibility,
            created_at: chrono::Utc::now(),
            metadata: latest.metadata.clone(),
        };

        self.register(new_schema.clone())?;
        Ok(new_schema)
    }

    /// Check compatibility between two schema versions
    pub fn check_compatibility(&self, old: &Schema, new: &Schema) -> Result<()> {
        let mode = new.compatibility;

        match mode {
            CompatibilityMode::None => Ok(()),
            CompatibilityMode::Backward => {
                // New schema must be able to read old data
                // All old fields must exist in new schema with compatible types
                for old_field in &old.fields {
                    match new.field(&old_field.name) {
                        Some(new_field) => {
                            if !types_compatible(&old_field.field_type, &new_field.field_type) {
                                return Err(DataForgeError::Schema(format!(
                                    "Field {} type changed from {:?} to {:?}",
                                    old_field.name, old_field.field_type, new_field.field_type
                                )));
                            }
                        }
                        None => {
                            // Field removed - only OK if it was nullable
                            if !old_field.nullable {
                                return Err(DataForgeError::Schema(format!(
                                    "Non-nullable field {} removed in new schema",
                                    old_field.name
                                )));
                            }
                        }
                    }
                }
                Ok(())
            }
            CompatibilityMode::Forward => {
                // Old schema must be able to read new data
                for new_field in &new.fields {
                    if !new_field.nullable
                        && !new_field.default_value.is_some()
                        && old.field(&new_field.name).is_none()
                    {
                        return Err(DataForgeError::Schema(format!(
                            "New non-nullable field {} without default added",
                            new_field.name
                        )));
                    }
                }
                Ok(())
            }
            CompatibilityMode::Full => {
                self.check_compatibility(old, &new.clone().with_compatibility(CompatibilityMode::Backward))?;
                self.check_compatibility(old, &new.clone().with_compatibility(CompatibilityMode::Forward))?;
                Ok(())
            }
        }
    }

    /// List all registered schema names
    pub fn list_schemas(&self) -> Vec<String> {
        self.schemas
            .iter()
            .map(|entry| entry.key().clone())
            .collect()
    }

    /// Get schema count
    pub fn schema_count(&self) -> usize {
        self.schemas.len()
    }

    /// Get total version count across all schemas
    pub fn total_versions(&self) -> usize {
        self.schemas.iter().map(|entry| entry.value().len()).sum()
    }
}

/// Check if two field types are compatible
fn types_compatible(old: &FieldType, new: &FieldType) -> bool {
    match (old, new) {
        (a, b) if a == b => true,
        // Widening conversions
        (FieldType::Int8, FieldType::Int16 | FieldType::Int32 | FieldType::Int64) => true,
        (FieldType::Int16, FieldType::Int32 | FieldType::Int64) => true,
        (FieldType::Int32, FieldType::Int64) => true,
        (FieldType::UInt8, FieldType::UInt16 | FieldType::UInt32 | FieldType::UInt64) => true,
        (FieldType::UInt16, FieldType::UInt32 | FieldType::UInt64) => true,
        (FieldType::UInt32, FieldType::UInt64) => true,
        (FieldType::Float32, FieldType::Float64) => true,
        // List element compatibility
        (FieldType::List(a), FieldType::List(b)) => types_compatible(a, b),
        // Map compatibility
        (FieldType::Map(k1, v1), FieldType::Map(k2, v2)) => {
            types_compatible(k1, k2) && types_compatible(v1, v2)
        }
        // Struct compatibility
        (FieldType::Struct(fields_a), FieldType::Struct(fields_b)) => {
            fields_a.len() == fields_b.len()
                && fields_a.iter().zip(fields_b).all(|(a, b)| {
                    a.name == b.name && types_compatible(&a.field_type, &b.field_type)
                })
        }
        _ => false,
    }
}

/// Builder for constructing schemas
pub struct SchemaBuilder {
    name: String,
    fields: Vec<SchemaField>,
    compatibility: CompatibilityMode,
    metadata: HashMap<String, String>,
}

impl SchemaBuilder {
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            fields: Vec::new(),
            compatibility: CompatibilityMode::Backward,
            metadata: HashMap::new(),
        }
    }

    pub fn field(mut self, name: impl Into<String>, field_type: FieldType) -> Self {
        self.fields.push(SchemaField::new(name, field_type));
        self
    }

    pub fn nullable_field(mut self, name: impl Into<String>, field_type: FieldType) -> Self {
        self.fields
            .push(SchemaField::new(name, field_type).nullable(true));
        self
    }

    pub fn compatibility(mut self, mode: CompatibilityMode) -> Self {
        self.compatibility = mode;
        self
    }

    pub fn metadata(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.metadata.insert(key.into(), value.into());
        self
    }

    pub fn build(self) -> Schema {
        Schema {
            id: Uuid::new_v4(),
            name: self.name,
            version: 1,
            fields: self.fields,
            compatibility: self.compatibility,
            created_at: chrono::Utc::now(),
            metadata: self.metadata,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_schema_creation() {
        let schema = Schema::new(
            "user_events",
            vec![
                SchemaField::new("id", FieldType::String),
                SchemaField::new("timestamp", FieldType::Timestamp),
                SchemaField::new("event_type", FieldType::String),
            ],
        );

        assert_eq!(schema.name, "user_events");
        assert_eq!(schema.version, 1);
        assert_eq!(schema.fields.len(), 3);
    }

    #[test]
    fn test_schema_builder() {
        let schema = SchemaBuilder::new("events")
            .field("id", FieldType::String)
            .field("value", FieldType::Float64)
            .nullable_field("description", FieldType::String)
            .compatibility(CompatibilityMode::Full)
            .metadata("team", "data")
            .build();

        assert_eq!(schema.fields.len(), 3);
        assert_eq!(schema.compatibility, CompatibilityMode::Full);
        assert!(schema.field("description").unwrap().nullable);
    }

    #[test]
    fn test_schema_registry() {
        let registry = SchemaRegistry::new();
        let schema = Schema::new("test", vec![SchemaField::new("id", FieldType::Int64)]);

        registry.register(schema.clone()).unwrap();

        let latest = registry.get_latest("test").unwrap();
        assert_eq!(latest.version, 1);
        assert_eq!(registry.schema_count(), 1);
    }

    #[test]
    fn test_schema_evolution_add_field() {
        let registry = SchemaRegistry::new();
        let schema = Schema::new("test", vec![SchemaField::new("id", FieldType::Int64)]);

        registry.register(schema).unwrap();

        let new_schema = registry
            .evolve(
                "test",
                &[EvolutionRule::AddField {
                    field: SchemaField::new("name", FieldType::String).nullable(true),
                    default_value: serde_json::Value::Null,
                }],
            )
            .unwrap();

        assert_eq!(new_schema.version, 2);
        assert_eq!(new_schema.fields.len(), 2);
    }

    #[test]
    fn test_schema_compatibility_backward() {
        let registry = SchemaRegistry::new();
        let v1 = Schema::new("test", vec![SchemaField::new("id", FieldType::Int64)]);

        registry.register(v1).unwrap();

        // Adding a nullable field should be backward compatible
        let v2 = Schema {
            id: uuid::Uuid::new_v4(),
            name: "test".into(),
            version: 2,
            fields: vec![
                SchemaField::new("id", FieldType::Int64),
                SchemaField::new("name", FieldType::String).nullable(true),
            ],
            compatibility: CompatibilityMode::Backward,
            created_at: chrono::Utc::now(),
            metadata: std::collections::HashMap::new(),
        };

        registry.register(v2).unwrap();
        assert_eq!(registry.get_latest("test").unwrap().version, 2);
    }

    #[test]
    fn test_schema_compatibility_violation() {
        let registry = SchemaRegistry::new();
        let v1 = Schema::new(
            "test",
            vec![SchemaField::new("id", FieldType::Int64).nullable(false)],
        );

        registry.register(v1).unwrap();

        // Removing a non-nullable field should fail
        let v2 = Schema::new("test", vec![]).with_compatibility(CompatibilityMode::Backward);

        let result = registry.register(v2);
        assert!(result.is_err());
    }

    #[test]
    fn test_types_compatible() {
        assert!(types_compatible(&FieldType::Int8, &FieldType::Int64));
        assert!(types_compatible(&FieldType::Float32, &FieldType::Float64));
        assert!(!types_compatible(&FieldType::String, &FieldType::Int64));
        assert!(types_compatible(
            &FieldType::List(Box::new(FieldType::Int32)),
            &FieldType::List(Box::new(FieldType::Int64))
        ));
    }
}
