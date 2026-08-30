use serde::{Deserialize, Serialize};

/// Dashboard metrics snapshot
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MetricsSnapshot {
    pub timestamp: chrono::DateTime<chrono::Utc>,
    pub pipeline: PipelineSnapshot,
    pub kafka: KafkaSnapshot,
    pub store: StoreSnapshot,
    pub system: SystemSnapshot,
}

/// Pipeline metrics snapshot
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PipelineSnapshot {
    pub pipelines_active: usize,
    pub records_processed_total: u64,
    pub records_per_second: f64,
    pub records_filtered_total: u64,
    pub duplicates_filtered_total: u64,
    pub errors_total: u64,
    pub avg_transform_latency_ms: f64,
    pub p99_transform_latency_ms: f64,
    pub backlog_records: u64,
}

/// Kafka metrics snapshot
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct KafkaSnapshot {
    pub messages_sent_total: u64,
    pub messages_consumed_total: u64,
    pub messages_processed_total: u64,
    pub bytes_sent_total: u64,
    pub bytes_received_total: u64,
    pub consumer_lag: u64,
    pub commit_count: u64,
    pub connection_status: String,
}

/// Store metrics snapshot
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StoreSnapshot {
    pub active_transactions: usize,
    pub committed_transactions: usize,
    pub aborted_transactions: usize,
    pub dedup_cache_size: usize,
    pub processed_ids_count: usize,
    pub memory_usage_bytes: u64,
}

/// System metrics snapshot
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SystemSnapshot {
    pub cpu_usage_percent: f64,
    pub memory_usage_mb: f64,
    pub uptime_seconds: u64,
    pub thread_count: usize,
}

/// Alert severity
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
pub enum AlertSeverity {
    Info,
    Warning,
    Critical,
}

/// Alert definition
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Alert {
    pub id: String,
    pub name: String,
    pub severity: AlertSeverity,
    pub message: String,
    pub timestamp: chrono::DateTime<chrono::Utc>,
    pub source: String,
    pub resolved: bool,
    pub resolved_at: Option<chrono::DateTime<chrono::Utc>>,
}

/// Alert rule
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AlertRule {
    pub name: String,
    pub metric: String,
    pub threshold: f64,
    pub comparison: ComparisonOp,
    pub severity: AlertSeverity,
    pub cooldown_seconds: u64,
    pub message_template: String,
}

/// Comparison operators for alerting
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ComparisonOp {
    GreaterThan,
    LessThan,
    Equals,
    NotEquals,
    GreaterThanOrEqual,
    LessThanOrEqual,
}

/// Dashboard server state
#[derive(Debug, Clone)]
pub struct DashboardState {
    pub metrics_history: Vec<MetricsSnapshot>,
    pub alerts: Vec<Alert>,
    pub alert_rules: Vec<AlertRule>,
    pub max_history_size: usize,
}

impl DashboardState {
    pub fn new() -> Self {
        Self {
            metrics_history: Vec::new(),
            alerts: Vec::new(),
            alert_rules: Vec::new(),
            max_history_size: 10_000,
        }
    }

    /// Record a metrics snapshot
    pub fn record_metrics(&mut self, snapshot: MetricsSnapshot) {
        self.metrics_history.push(snapshot);
        if self.metrics_history.len() > self.max_history_size {
            self.metrics_history.remove(0);
        }
    }

    /// Add an alert
    pub fn add_alert(&mut self, alert: Alert) {
        self.alerts.push(alert);
    }

    /// Resolve an alert
    pub fn resolve_alert(&mut self, alert_id: &str) {
        for alert in &mut self.alerts {
            if alert.id == alert_id {
                alert.resolved = true;
                alert.resolved_at = Some(chrono::Utc::now());
                break;
            }
        }
    }

    /// Get active (unresolved) alerts
    pub fn active_alerts(&self) -> Vec<&Alert> {
        self.alerts.iter().filter(|a| !a.resolved).collect()
    }

    /// Get alerts by severity
    pub fn alerts_by_severity(&self, severity: AlertSeverity) -> Vec<&Alert> {
        self.alerts
            .iter()
            .filter(|a| a.severity == severity && !a.resolved)
            .collect()
    }

    /// Add an alert rule
    pub fn add_rule(&mut self, rule: AlertRule) {
        self.alert_rules.push(rule);
    }

    /// Evaluate alert rules against current metrics
    pub fn evaluate_rules(&mut self, snapshot: &MetricsSnapshot) -> Vec<Alert> {
        let mut new_alerts = Vec::new();

        for rule in &self.alert_rules {
            let value = self.extract_metric(&rule.metric, snapshot);
            let triggered = match rule.comparison {
                ComparisonOp::GreaterThan => value > rule.threshold,
                ComparisonOp::LessThan => value < rule.threshold,
                ComparisonOp::Equals => (value - rule.threshold).abs() < f64::EPSILON,
                ComparisonOp::NotEquals => (value - rule.threshold).abs() >= f64::EPSILON,
                ComparisonOp::GreaterThanOrEqual => value >= rule.threshold,
                ComparisonOp::LessThanOrEqual => value <= rule.threshold,
            };

            if triggered {
                // Check cooldown
                let recent = self.alerts.iter().any(|a| {
                    a.name == rule.name
                        && !a.resolved
                        && (chrono::Utc::now() - a.timestamp).num_seconds()
                            < rule.cooldown_seconds as i64
                });

                if !recent {
                    let alert = Alert {
                        id: format!("alert-{}", uuid::Uuid::new_v4()),
                        name: rule.name.clone(),
                        severity: rule.severity.clone(),
                        message: rule.message_template.clone(),
                        timestamp: chrono::Utc::now(),
                        source: rule.metric.clone(),
                        resolved: false,
                        resolved_at: None,
                    };
                    new_alerts.push(alert);
                }
            }
        }

        // Add alerts after the immutable borrow of self.alert_rules ends
        for alert in &new_alerts {
            self.add_alert(alert.clone());
        }

        new_alerts
    }

    /// Extract a metric value from snapshot by path
    fn extract_metric(&self, metric: &str, snapshot: &MetricsSnapshot) -> f64 {
        match metric {
            "records_per_second" => snapshot.pipeline.records_per_second,
            "errors_total" => snapshot.pipeline.errors_total as f64,
            "duplicates_filtered_total" => snapshot.pipeline.duplicates_filtered_total as f64,
            "avg_transform_latency_ms" => snapshot.pipeline.avg_transform_latency_ms,
            "p99_transform_latency_ms" => snapshot.pipeline.p99_transform_latency_ms,
            "backlog_records" => snapshot.pipeline.backlog_records as f64,
            "consumer_lag" => snapshot.kafka.consumer_lag as f64,
            "active_transactions" => snapshot.store.active_transactions as f64,
            "cpu_usage_percent" => snapshot.system.cpu_usage_percent,
            "memory_usage_mb" => snapshot.system.memory_usage_mb,
            _ => 0.0,
        }
    }

    /// Get latest metrics snapshot
    pub fn latest_metrics(&self) -> Option<&MetricsSnapshot> {
        self.metrics_history.last()
    }

    /// Get metrics history for a time range
    pub fn metrics_range(
        &self,
        from: chrono::DateTime<chrono::Utc>,
        to: chrono::DateTime<chrono::Utc>,
    ) -> Vec<&MetricsSnapshot> {
        self.metrics_history
            .iter()
            .filter(|m| m.timestamp >= from && m.timestamp <= to)
            .collect()
    }

    /// Generate HTML dashboard
    pub fn render_html(&self) -> String {
        let latest = self.latest_metrics();
        let active_alerts = self.active_alerts();

        let mut html = String::new();
        html.push_str("<!DOCTYPE html>\n<html>\n<head>\n");
        html.push_str("<title>DataForge Dashboard</title>\n");
        html.push_str("<style>\n");
        html.push_str(include_str!("dashboard.css"));
        html.push_str("</style>\n</head>\n<body>\n");

        html.push_str("<div class=\"container\">\n");
        html.push_str("<h1>DataForge Pipeline Dashboard</h1>\n");

        // Alerts section
        if !active_alerts.is_empty() {
            html.push_str("<div class=\"alerts\">\n<h2>Active Alerts</h2>\n");
            for alert in active_alerts {
                let severity_class = match alert.severity {
                    AlertSeverity::Info => "info",
                    AlertSeverity::Warning => "warning",
                    AlertSeverity::Critical => "critical",
                };
                html.push_str(&format!(
                    "<div class=\"alert {}\">{}: {}</div>\n",
                    severity_class, alert.name, alert.message
                ));
            }
            html.push_str("</div>\n");
        }

        // Metrics section
        if let Some(m) = latest {
            html.push_str("<div class=\"metrics\">\n");
            html.push_str("<h2>Pipeline Metrics</h2>\n");
            html.push_str(&format!(
                "<div class=\"metric\"><span class=\"label\">Records/sec:</span> {:.2}</div>\n",
                m.pipeline.records_per_second
            ));
            html.push_str(&format!(
                "<div class=\"metric\"><span class=\"label\">Processed:</span> {}</div>\n",
                m.pipeline.records_processed_total
            ));
            html.push_str(&format!(
                "<div class=\"metric\"><span class=\"label\">Errors:</span> {}</div>\n",
                m.pipeline.errors_total
            ));
            html.push_str(&format!(
                "<div class=\"metric\"><span class=\"label\">Duplicates Filtered:</span> {}</div>\n",
                m.pipeline.duplicates_filtered_total
            ));
            html.push_str(&format!(
                "<div class=\"metric\"><span class=\"label\">Avg Latency:</span> {:.2} ms</div>\n",
                m.pipeline.avg_transform_latency_ms
            ));

            html.push_str("<h2>Kafka Metrics</h2>\n");
            html.push_str(&format!(
                "<div class=\"metric\"><span class=\"label\">Sent:</span> {}</div>\n",
                m.kafka.messages_sent_total
            ));
            html.push_str(&format!(
                "<div class=\"metric\"><span class=\"label\">Consumed:</span> {}</div>\n",
                m.kafka.messages_consumed_total
            ));
            html.push_str(&format!(
                "<div class=\"metric\"><span class=\"label\">Consumer Lag:</span> {}</div>\n",
                m.kafka.consumer_lag
            ));

            html.push_str("<h2>Store Metrics</h2>\n");
            html.push_str(&format!(
                "<div class=\"metric\"><span class=\"label\">Active Transactions:</span> {}</div>\n",
                m.store.active_transactions
            ));
            html.push_str(&format!(
                "<div class=\"metric\"><span class=\"label\">Committed:</span> {}</div>\n",
                m.store.committed_transactions
            ));

            html.push_str("<h2>System</h2>\n");
            html.push_str(&format!(
                "<div class=\"metric\"><span class=\"label\">CPU:</span> {:.1}%</div>\n",
                m.system.cpu_usage_percent
            ));
            html.push_str(&format!(
                "<div class=\"metric\"><span class=\"label\">Memory:</span> {:.1} MB</div>\n",
                m.system.memory_usage_mb
            ));
            html.push_str(&format!(
                "<div class=\"metric\"><span class=\"label\">Uptime:</span> {}s</div>\n",
                m.system.uptime_seconds
            ));

            html.push_str("</div>\n");
        }

        html.push_str("</div>\n</body>\n</html>");
        html
    }
}

impl Default for DashboardState {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_dashboard_creation() {
        let dashboard = DashboardState::new();
        assert_eq!(dashboard.metrics_history.len(), 0);
        assert_eq!(dashboard.alerts.len(), 0);
    }

    #[test]
    fn test_record_metrics() {
        let mut dashboard = DashboardState::new();
        let snapshot = MetricsSnapshot {
            timestamp: chrono::Utc::now(),
            pipeline: PipelineSnapshot {
                pipelines_active: 2,
                records_processed_total: 1000,
                records_per_second: 100.0,
                records_filtered_total: 50,
                duplicates_filtered_total: 10,
                errors_total: 0,
                avg_transform_latency_ms: 5.0,
                p99_transform_latency_ms: 25.0,
                backlog_records: 0,
            },
            kafka: KafkaSnapshot {
                messages_sent_total: 500,
                messages_consumed_total: 450,
                messages_processed_total: 440,
                bytes_sent_total: 1024000,
                bytes_received_total: 921600,
                consumer_lag: 10,
                commit_count: 100,
                connection_status: "connected".into(),
            },
            store: StoreSnapshot {
                active_transactions: 0,
                committed_transactions: 100,
                aborted_transactions: 0,
                dedup_cache_size: 500,
                processed_ids_count: 1000,
                memory_usage_bytes: 1048576,
            },
            system: SystemSnapshot {
                cpu_usage_percent: 25.5,
                memory_usage_mb: 512.0,
                uptime_seconds: 3600,
                thread_count: 8,
            },
        };

        dashboard.record_metrics(snapshot);
        assert_eq!(dashboard.metrics_history.len(), 1);
        assert!(dashboard.latest_metrics().is_some());
    }

    #[test]
    fn test_alert_management() {
        let mut dashboard = DashboardState::new();

        let alert = Alert {
            id: "test-alert".into(),
            name: "High Error Rate".into(),
            severity: AlertSeverity::Warning,
            message: "Error rate exceeded threshold".into(),
            timestamp: chrono::Utc::now(),
            source: "pipeline".into(),
            resolved: false,
            resolved_at: None,
        };

        dashboard.add_alert(alert);
        assert_eq!(dashboard.active_alerts().len(), 1);

        dashboard.resolve_alert("test-alert");
        assert_eq!(dashboard.active_alerts().len(), 0);
    }

    #[test]
    fn test_alert_rules() {
        let mut dashboard = DashboardState::new();

        let rule = AlertRule {
            name: "High Error Rate".into(),
            metric: "errors_total".into(),
            threshold: 10.0,
            comparison: ComparisonOp::GreaterThan,
            severity: AlertSeverity::Warning,
            cooldown_seconds: 60,
            message_template: "Errors exceeded threshold: {value}".into(),
        };

        dashboard.add_rule(rule);

        let snapshot = MetricsSnapshot {
            timestamp: chrono::Utc::now(),
            pipeline: PipelineSnapshot {
                pipelines_active: 1,
                records_processed_total: 100,
                records_per_second: 10.0,
                records_filtered_total: 5,
                duplicates_filtered_total: 1,
                errors_total: 15,
                avg_transform_latency_ms: 2.0,
                p99_transform_latency_ms: 10.0,
                backlog_records: 0,
            },
            kafka: KafkaSnapshot {
                messages_sent_total: 50,
                messages_consumed_total: 50,
                messages_processed_total: 35,
                bytes_sent_total: 1024,
                bytes_received_total: 1024,
                consumer_lag: 0,
                commit_count: 10,
                connection_status: "connected".into(),
            },
            store: StoreSnapshot {
                active_transactions: 0,
                committed_transactions: 10,
                aborted_transactions: 0,
                dedup_cache_size: 100,
                processed_ids_count: 100,
                memory_usage_bytes: 512000,
            },
            system: SystemSnapshot {
                cpu_usage_percent: 10.0,
                memory_usage_mb: 256.0,
                uptime_seconds: 600,
                thread_count: 4,
            },
        };

        let alerts = dashboard.evaluate_rules(&snapshot);
        assert_eq!(alerts.len(), 1);
        assert_eq!(alerts[0].name, "High Error Rate");
    }

    #[test]
    fn test_metrics_history_limit() {
        let mut dashboard = DashboardState::new();
        dashboard.max_history_size = 5;

        for i in 0..10 {
            dashboard.record_metrics(MetricsSnapshot {
                timestamp: chrono::Utc::now(),
                pipeline: PipelineSnapshot {
                    pipelines_active: 1,
                    records_processed_total: i,
                    records_per_second: 1.0,
                    records_filtered_total: 0,
                    duplicates_filtered_total: 0,
                    errors_total: 0,
                    avg_transform_latency_ms: 1.0,
                    p99_transform_latency_ms: 1.0,
                    backlog_records: 0,
                },
                kafka: KafkaSnapshot {
                    messages_sent_total: 0,
                    messages_consumed_total: 0,
                    messages_processed_total: 0,
                    bytes_sent_total: 0,
                    bytes_received_total: 0,
                    consumer_lag: 0,
                    commit_count: 0,
                    connection_status: "disconnected".into(),
                },
                store: StoreSnapshot {
                    active_transactions: 0,
                    committed_transactions: 0,
                    aborted_transactions: 0,
                    dedup_cache_size: 0,
                    processed_ids_count: 0,
                    memory_usage_bytes: 0,
                },
                system: SystemSnapshot {
                    cpu_usage_percent: 0.0,
                    memory_usage_mb: 0.0,
                    uptime_seconds: 0,
                    thread_count: 0,
                },
            });
        }

        assert_eq!(dashboard.metrics_history.len(), 5);
    }

    #[test]
    fn test_render_html() {
        let mut dashboard = DashboardState::new();
        dashboard.record_metrics(MetricsSnapshot {
            timestamp: chrono::Utc::now(),
            pipeline: PipelineSnapshot {
                pipelines_active: 1,
                records_processed_total: 1000,
                records_per_second: 100.0,
                records_filtered_total: 50,
                duplicates_filtered_total: 10,
                errors_total: 0,
                avg_transform_latency_ms: 5.0,
                p99_transform_latency_ms: 25.0,
                backlog_records: 0,
            },
            kafka: KafkaSnapshot {
                messages_sent_total: 500,
                messages_consumed_total: 500,
                messages_processed_total: 500,
                bytes_sent_total: 1024000,
                bytes_received_total: 1024000,
                consumer_lag: 0,
                commit_count: 100,
                connection_status: "connected".into(),
            },
            store: StoreSnapshot {
                active_transactions: 0,
                committed_transactions: 100,
                aborted_transactions: 0,
                dedup_cache_size: 500,
                processed_ids_count: 1000,
                memory_usage_bytes: 1048576,
            },
            system: SystemSnapshot {
                cpu_usage_percent: 25.0,
                memory_usage_mb: 512.0,
                uptime_seconds: 3600,
                thread_count: 8,
            },
        });

        let html = dashboard.render_html();
        assert!(html.contains("DataForge Pipeline Dashboard"));
        assert!(html.contains("Records/sec"));
        assert!(html.contains("100.00"));
    }
}
