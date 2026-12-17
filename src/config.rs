use humantime_serde::re::humantime;
use serde::{Deserialize, Serialize};
use std::{collections::HashMap, time::Duration};
use thiserror::Error;
use tracing::warn;

use crate::validator::Validator;

#[derive(Error, Debug)]
pub enum ConfigValidationError {
    #[error("No queues configured")]
    NoQueues,

    #[error("No brokers configured")]
    NoBrokers,

    #[error("Queue '{queue_name}' has invalid parallelism: {parallelism} (must be >= 1)")]
    InvalidParallelism {
        queue_name: String,
        parallelism: usize,
    },

    #[error("Queue '{queue_name}' references unknown broker '{broker_name}'")]
    UnknownBroker {
        queue_name: String,
        broker_name: String,
    },

    #[error("Queue '{queue_name}' has no broker configured and no default broker available")]
    NoBrokerAvailable { queue_name: String },

    #[error("Queue '{queue_name}' has invalid queue name (must not be empty and contain only valid characters)")]
    InvalidQueueName { queue_name: String },

    #[error(
        "Queue '{queue_name}' has invalid batch_size: {batch_size} (must be between 1 and 1000)"
    )]
    InvalidBatchSize { queue_name: String, batch_size: i32 },

    #[error("Queue '{queue_name}' has invalid visibility_timeout: {timeout}s (must be between 1 and 3600 seconds)")]
    InvalidVisibilityTimeout { queue_name: String, timeout: i32 },

    #[error("Queue '{queue_name}' has invalid poll_interval: {interval:?} (must be between 10ms and 30s)")]
    InvalidPollInterval {
        queue_name: String,
        interval: Duration,
    },

    #[error("PGMQ connection URL is invalid or empty")]
    InvalidConnectionUrl,

    #[error("PGMQ max_connections is invalid: {max_connections} (must be between 1 and 100)")]
    InvalidMaxConnections { max_connections: u32 },

    #[error("Broker '{broker_name}' has invalid configuration: {reason}")]
    InvalidBrokerConfig { broker_name: String, reason: String },

    #[error("Dead-letter routing cycle at queue '{queue_name}'")]
    DeadLetterCycle { queue_name: String },

    #[error("Duplicate queue name: '{queue_name}'")]
    DuplicateQueueName { queue_name: String },

    #[error("Queue '{queue_name}' uses pop fetch mode, which removes messages at fetch time; dead_letter_queue is required so messages that fail transformation or broker delivery are preserved instead of lost")]
    PopModeRequiresDeadLetterQueue { queue_name: String },

    #[error("Metrics configuration is invalid: {reason}")]
    InvalidMetricsConfig { reason: String },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Config {
    pub pgmq: PgmqConfig,
    pub brokers: HashMap<String, BrokerConfig>,
    /// Default broker name for queues that don't specify their own broker
    #[serde(default)]
    pub default_broker: Option<String>,
    /// Legacy field - if default_broker is not set, falls back to this
    #[serde(default)]
    pub broker_name: Option<String>,
    pub queues: Vec<QueueConfig>,
    #[serde(default)]
    pub metrics: MetricsConfig,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PgmqConfig {
    /// May be omitted from the TOML file and supplied via the
    /// PGMQ_RELAY_CONNECTION_URL environment variable instead (the environment wins
    /// when both are set), so the database password never has to live in a config file.
    #[serde(default)]
    #[serde(deserialize_with = "validate_connection_url")]
    pub connection_url: String,
    #[serde(default = "default_max_connections")]
    #[serde(deserialize_with = "validate_max_connections")]
    pub max_connections: u32,
}

pub const CONNECTION_URL_ENV_VAR: &str = "PGMQ_RELAY_CONNECTION_URL";

fn validate_connection_url<'de, D>(deserializer: D) -> Result<String, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let url = String::deserialize(deserializer)?;
    if url.trim().is_empty() {
        return Err(serde::de::Error::custom("connection_url cannot be empty"));
    }
    if !url.starts_with("postgres://") && !url.starts_with("postgresql://") {
        return Err(serde::de::Error::custom(
            "connection_url must start with 'postgres://' or 'postgresql://'",
        ));
    }
    Ok(url)
}

fn validate_max_connections<'de, D>(deserializer: D) -> Result<u32, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let max_connections = u32::deserialize(deserializer)?;
    if max_connections == 0 || max_connections > 100 {
        return Err(serde::de::Error::custom(
            "max_connections must be between 1 and 100",
        ));
    }
    Ok(max_connections)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum BrokerConfig {
    #[serde(rename = "kafka")]
    Kafka(crate::brokers::kafka::KafkaConfig),
    #[serde(rename = "nats")]
    Nats(crate::brokers::nats::NatsConfig),
    #[serde(rename = "rabbitmq")]
    RabbitMQ(crate::brokers::rabbitmq::RabbitMQConfig),
}

impl BrokerConfig {
    /// Get the broker type as a string
    pub fn broker_type(&self) -> &str {
        match self {
            BrokerConfig::Kafka(_) => "kafka",
            BrokerConfig::Nats(_) => "nats",
            BrokerConfig::RabbitMQ(_) => "rabbitmq",
        }
    }
}

impl Config {
    /// Get the list of workers to create based on configuration
    /// Creates workers automatically based on queue parallelism settings
    pub fn get_workers(&self) -> Vec<WorkerConfig> {
        let mut workers = Vec::new();

        for queue in &self.queues {
            let effective_broker = queue
                .effective_broker_name(self)
                .expect("No broker configured for queue and no default broker available")
                .to_string();

            for worker_index in 0..queue.parallelism {
                let worker_name = if queue.parallelism == 1 {
                    format!("{}-worker", queue.queue_name)
                } else {
                    format!("{}-worker-{}", queue.queue_name, worker_index + 1)
                };

                workers.push(WorkerConfig {
                    name: worker_name,
                    broker_name: effective_broker.clone(),
                    queue: queue.clone(),
                    poll_interval: queue.poll_interval,
                    batch_size: queue.batch_size,
                    visibility_timeout_seconds: queue.visibility_timeout_seconds,
                });
            }
        }

        workers
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkerConfig {
    pub name: String,
    pub broker_name: String,
    pub queue: QueueConfig,

    #[serde(default = "default_poll_interval")]
    #[serde(with = "humantime_serde")]
    pub poll_interval: Duration,

    #[serde(default = "default_batch_size")]
    pub batch_size: i32,

    #[serde(default = "default_visibility_timeout")]
    pub visibility_timeout_seconds: i32,
}

/// Fetch mode configuration - determines how messages are fetched from the queue
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub enum FetchMode {
    /// Regular polling using pgmq.read() - simple queue polling
    #[serde(rename = "regular")]
    Regular,

    /// Long-polling using pgmq.read_with_poll() - waits for messages if queue is empty
    /// Reduces polling overhead by waiting max_poll_seconds before returning empty
    #[serde(rename = "read_with_poll")]
    ReadWithPoll,

    /// FIFO grouped reading using pgmq.read_grouped() - messages with same group ID processed in order
    /// Fills batch from earliest available group first
    #[serde(rename = "read_grouped")]
    ReadGrouped,

    /// FIFO grouped reading with long-polling using pgmq.read_grouped_with_poll()
    /// Combines grouped FIFO reading with polling wait
    #[serde(rename = "read_grouped_with_poll")]
    ReadGroupedWithPoll,

    /// Round-robin FIFO grouped reading using pgmq.read_grouped_rr()
    /// Distributes messages fairly across different FIFO groups
    #[serde(rename = "read_grouped_rr")]
    ReadGroupedRoundRobin,

    /// Round-robin FIFO grouped reading with long-polling using pgmq.read_grouped_rr_with_poll()
    /// Combines round-robin grouped reading with polling wait
    #[serde(rename = "read_grouped_rr_with_poll")]
    ReadGroupedRoundRobinWithPoll,

    /// Read one visible head message from each FIFO group using pgmq.read_grouped_head()
    /// Returns up to qty groups/messages, preserving per-group head-of-line ordering.
    #[serde(rename = "read_grouped_head")]
    ReadGroupedHead,

    /// Read one visible head message from each FIFO group with long-polling.
    #[serde(rename = "read_grouped_head_with_poll")]
    ReadGroupedHeadWithPoll,

    /// Pop messages using pgmq.pop() - reads and deletes in one operation
    /// WARNING: At-most-once delivery semantics - messages deleted immediately
    #[serde(rename = "pop")]
    Pop,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QueueConfig {
    #[serde(deserialize_with = "validate_queue_name")]
    pub queue_name: String,
    /// Destination topic name. If not provided, defaults to queue_name
    #[serde(default)]
    pub destination_topic: Option<String>,
    pub message_transformation: Option<MessageTransformation>,

    /// Fetch mode configuration. Defaults to Regular if not specified
    #[serde(default = "default_fetch_mode")]
    pub fetch_mode: FetchMode,

    /// Maximum poll duration for polling-based fetch modes (read_with_poll variants)
    /// How long to wait for messages before returning empty. Defaults to 5 seconds.
    #[serde(default = "default_max_poll_seconds")]
    pub max_poll_seconds: i32,

    /// Poll interval in milliseconds for polling-based fetch modes
    /// How frequently to check for new messages during poll wait. Defaults to 100ms.
    #[serde(default = "default_poll_interval_ms")]
    pub poll_interval_ms: i32,

    /// Field to use as message key for broker ordering
    #[serde(default = "default_key_field")]
    pub key_field: String,

    /// Whether to archive messages instead of deleting them after successful processing
    /// When true, messages are moved to the archive table for long-term retention
    /// When false (default), messages are permanently deleted
    #[serde(default)]
    pub archive_messages: bool,

    /// Optional PGMQ queue to route messages that fail transformation (poison messages).
    /// When set, a message that cannot be transformed is re-enqueued onto this queue and
    /// removed from the source queue, preventing head-of-line blocking. When unset, a
    /// failing message is left in the source queue (it becomes visible again after the
    /// visibility timeout) and is retried without blocking the rest of the batch.
    #[serde(default)]
    pub dead_letter_queue: Option<String>,

    /// Number of parallel workers to spawn for this queue (default: 1)
    /// Can be overridden with PGMQ_RELAY_DEFAULT_PARALLELISM env var
    #[serde(default = "default_parallelism")]
    pub parallelism: usize,

    /// Polling interval for this queue
    /// Can be overridden with PGMQ_RELAY_DEFAULT_POLL_INTERVAL env var
    #[serde(default = "default_poll_interval")]
    #[serde(with = "humantime_serde")]
    pub poll_interval: Duration,

    /// Batch size for processing messages from this queue
    /// Can be overridden with PGMQ_RELAY_DEFAULT_BATCH_SIZE env var
    #[serde(default = "default_batch_size")]
    #[serde(deserialize_with = "validate_batch_size")]
    pub batch_size: i32,

    /// Visibility timeout for messages from this queue
    /// Can be overridden with PGMQ_RELAY_DEFAULT_VISIBILITY_TIMEOUT env var
    #[serde(default = "default_visibility_timeout")]
    #[serde(deserialize_with = "validate_visibility_timeout")]
    pub visibility_timeout_seconds: i32,

    /// Broker to use for this specific queue. If not specified, uses the default broker
    #[serde(default)]
    pub broker_name: Option<String>,
}

impl QueueConfig {
    /// Get the effective destination topic name
    /// If destination_topic is not configured, uses queue_name as fallback
    pub fn effective_destination_topic(&self) -> &str {
        self.destination_topic
            .as_deref()
            .unwrap_or(&self.queue_name)
    }

    /// Get the effective broker name for this queue
    /// Precedence: queue.broker_name > config.default_broker > config.broker_name
    pub fn effective_broker_name<'a>(&'a self, config: &'a Config) -> Option<&'a str> {
        self.broker_name
            .as_deref()
            .or(config.default_broker.as_deref())
            .or(config.broker_name.as_deref())
    }
}

fn default_key_field() -> String {
    "message_id".to_string()
}

fn default_fetch_mode() -> FetchMode {
    FetchMode::Regular
}

fn default_max_poll_seconds() -> i32 {
    std::env::var("PGMQ_RELAY_DEFAULT_MAX_POLL_SECONDS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(5)
}

fn default_poll_interval_ms() -> i32 {
    std::env::var("PGMQ_RELAY_DEFAULT_POLL_INTERVAL_MS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(100)
}

fn validate_queue_name<'de, D>(deserializer: D) -> Result<String, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let queue_name = String::deserialize(deserializer)?;
    if queue_name.trim().is_empty() {
        return Err(serde::de::Error::custom("queue_name cannot be empty"));
    }
    if !queue_name
        .chars()
        .all(|c| c.is_alphanumeric() || c == '_' || c == '-')
    {
        return Err(serde::de::Error::custom(
            "queue_name must contain only alphanumeric characters, underscores, and hyphens",
        ));
    }
    Ok(queue_name)
}

fn validate_batch_size<'de, D>(deserializer: D) -> Result<i32, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let batch_size = i32::deserialize(deserializer)?;
    if batch_size <= 0 || batch_size > 1000 {
        return Err(serde::de::Error::custom(
            "batch_size must be between 1 and 1000",
        ));
    }
    Ok(batch_size)
}

fn validate_visibility_timeout<'de, D>(deserializer: D) -> Result<i32, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let timeout = i32::deserialize(deserializer)?;
    if timeout <= 0 || timeout > 3600 {
        return Err(serde::de::Error::custom(
            "visibility_timeout_seconds must be between 1 and 3600 seconds",
        ));
    }
    Ok(timeout)
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum MessageTransformation {
    #[serde(rename = "passthrough")]
    #[default]
    Passthrough,
    #[serde(rename = "json_extract")]
    JsonExtract { field: String },
    #[serde(rename = "custom_template")]
    CustomTemplate { template: String },
}

fn default_parallelism() -> usize {
    std::env::var("PGMQ_RELAY_DEFAULT_PARALLELISM")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(1)
}

fn default_poll_interval() -> Duration {
    std::env::var("PGMQ_RELAY_DEFAULT_POLL_INTERVAL")
        .ok()
        .and_then(|v| humantime::parse_duration(&v).ok())
        .unwrap_or_else(|| Duration::from_millis(250))
}

fn default_batch_size() -> i32 {
    std::env::var("PGMQ_RELAY_DEFAULT_BATCH_SIZE")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(10)
}

fn default_visibility_timeout() -> i32 {
    std::env::var("PGMQ_RELAY_DEFAULT_VISIBILITY_TIMEOUT")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(30)
}

fn default_max_connections() -> u32 {
    std::env::var("PGMQ_RELAY_DEFAULT_MAX_CONNECTIONS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(10)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MetricsConfig {
    #[serde(default = "default_metrics_enabled")]
    pub enabled: bool,

    #[serde(default = "default_metrics_bind_address")]
    pub bind_address: String,

    #[serde(default = "default_metrics_port")]
    pub port: u16,
}

impl Default for MetricsConfig {
    fn default() -> Self {
        Self {
            enabled: default_metrics_enabled(),
            bind_address: default_metrics_bind_address(),
            port: default_metrics_port(),
        }
    }
}

fn default_metrics_enabled() -> bool {
    true
}

fn default_metrics_bind_address() -> String {
    "0.0.0.0".to_string()
}

fn default_metrics_port() -> u16 {
    9090
}

impl Config {
    pub fn from_file(path: &str) -> Result<Self, Box<dyn std::error::Error>> {
        let content = std::fs::read_to_string(path)?;
        let config = toml::from_str::<Config>(&content)?.with_env_overrides();
        config.validate()?;
        Ok(config)
    }

    /// Environment overrides applied after parsing, before validation. Unlike the
    /// `PGMQ_RELAY_DEFAULT_*` variables (which only fill in omitted fields), these win
    /// over the file so secrets can be injected without editing it.
    fn with_env_overrides(mut self) -> Self {
        if let Ok(url) = std::env::var(CONNECTION_URL_ENV_VAR) {
            self.pgmq.connection_url = url;
        }
        self
    }

    /// Comprehensive configuration validation with detailed error reporting
    pub fn validate(&self) -> Result<(), ConfigValidationError> {
        self.validate_pgmq_config()?;

        self.validate_brokers_config()?;

        self.validate_queues_config()?;

        self.validate_metrics_config()?;

        self.validate_cross_references()?;

        Ok(())
    }

    fn validate_pgmq_config(&self) -> Result<(), ConfigValidationError> {
        if self.pgmq.connection_url.trim().is_empty() {
            return Err(ConfigValidationError::InvalidConnectionUrl);
        }

        if !self.pgmq.connection_url.starts_with("postgres://")
            && !self.pgmq.connection_url.starts_with("postgresql://")
        {
            return Err(ConfigValidationError::InvalidConnectionUrl);
        }

        if self.pgmq.max_connections == 0 || self.pgmq.max_connections > 100 {
            return Err(ConfigValidationError::InvalidMaxConnections {
                max_connections: self.pgmq.max_connections,
            });
        }

        Ok(())
    }

    fn validate_brokers_config(&self) -> Result<(), ConfigValidationError> {
        if self.brokers.is_empty() {
            return Err(ConfigValidationError::NoBrokers);
        }

        for (broker_name, broker_config) in &self.brokers {
            self.validate_broker_config(broker_name, broker_config)?;
        }

        Ok(())
    }

    fn validate_broker_config(
        &self,
        broker_name: &str,
        broker_config: &BrokerConfig,
    ) -> Result<(), ConfigValidationError> {
        let validation_result = match broker_config {
            BrokerConfig::Kafka(kafka_config) => kafka_config.validate(),
            BrokerConfig::RabbitMQ(rabbitmq_config) => rabbitmq_config.validate(),
            BrokerConfig::Nats(nats_config) => nats_config.validate(),
        };

        validation_result.map_err(|reason| ConfigValidationError::InvalidBrokerConfig {
            broker_name: broker_name.to_string(),
            reason,
        })
    }

    fn validate_queues_config(&self) -> Result<(), ConfigValidationError> {
        if self.queues.is_empty() {
            return Err(ConfigValidationError::NoQueues);
        }

        let mut queue_names = std::collections::HashSet::new();
        for queue in &self.queues {
            if !queue_names.insert(&queue.queue_name) {
                return Err(ConfigValidationError::DuplicateQueueName {
                    queue_name: queue.queue_name.clone(),
                });
            }
        }

        for queue in &self.queues {
            self.validate_queue_config(queue)?;
        }

        // Each queue has at most one outgoing route. Remove traversed edges so
        // shared tails are checked only once, even for long chains.
        let mut routes: HashMap<_, _> = self
            .queues
            .iter()
            .filter_map(|queue| {
                Some((
                    queue.queue_name.as_str(),
                    queue.dead_letter_queue.as_deref()?,
                ))
            })
            .collect();
        let mut path = std::collections::HashSet::new();
        for queue in &self.queues {
            path.clear();
            let mut current = queue.queue_name.as_str();
            while let Some(next) = routes.remove(current) {
                path.insert(current);
                if path.contains(next) {
                    return Err(ConfigValidationError::DeadLetterCycle {
                        queue_name: next.to_owned(),
                    });
                }
                current = next;
            }
        }

        Ok(())
    }

    fn validate_queue_config(&self, queue: &QueueConfig) -> Result<(), ConfigValidationError> {
        if queue.queue_name.trim().is_empty() {
            return Err(ConfigValidationError::InvalidQueueName {
                queue_name: queue.queue_name.clone(),
            });
        }

        if !queue
            .queue_name
            .chars()
            .all(|c| c.is_alphanumeric() || c == '_' || c == '-')
        {
            return Err(ConfigValidationError::InvalidQueueName {
                queue_name: queue.queue_name.clone(),
            });
        }

        if queue.parallelism == 0 {
            return Err(ConfigValidationError::InvalidParallelism {
                queue_name: queue.queue_name.clone(),
                parallelism: queue.parallelism,
            });
        }

        if queue.batch_size <= 0 || queue.batch_size > 1000 {
            return Err(ConfigValidationError::InvalidBatchSize {
                queue_name: queue.queue_name.clone(),
                batch_size: queue.batch_size,
            });
        }

        if queue.visibility_timeout_seconds <= 0 || queue.visibility_timeout_seconds > 3600 {
            return Err(ConfigValidationError::InvalidVisibilityTimeout {
                queue_name: queue.queue_name.clone(),
                timeout: queue.visibility_timeout_seconds,
            });
        }

        let min_interval = Duration::from_millis(10);
        let max_interval = Duration::from_secs(30);
        if queue.poll_interval < min_interval || queue.poll_interval > max_interval {
            return Err(ConfigValidationError::InvalidPollInterval {
                queue_name: queue.queue_name.clone(),
                interval: queue.poll_interval,
            });
        }

        if queue.key_field.trim().is_empty() {
            return Err(ConfigValidationError::InvalidBrokerConfig {
                broker_name: "queue_config".to_string(),
                reason: format!("Queue '{}' has empty key_field", queue.queue_name),
            });
        }

        // Dead-letter queue names get the same character rules as queue names; a typo
        // here would otherwise only surface when the first poison message fails to route.
        if let Some(dlq) = &queue.dead_letter_queue {
            let valid = !dlq.trim().is_empty()
                && dlq
                    .chars()
                    .all(|c| c.is_alphanumeric() || c == '_' || c == '-');
            if !valid {
                return Err(ConfigValidationError::InvalidQueueName {
                    queue_name: dlq.clone(),
                });
            }
        }

        match queue.fetch_mode {
            FetchMode::Pop => {
                // Pop deletes at fetch time, so a message that then fails transformation
                // or broker delivery has nowhere to be retried from. Requiring a DLQ
                // turns that silent loss into a recoverable dead-letter entry.
                if queue.dead_letter_queue.is_none() {
                    return Err(ConfigValidationError::PopModeRequiresDeadLetterQueue {
                        queue_name: queue.queue_name.clone(),
                    });
                }

                warn!(
                    queue_name = %queue.queue_name,
                    "Queue '{}' uses pop fetch mode; PGMQ removes messages before broker delivery, so messages can still be lost if the relay crashes mid-batch or the dead-letter write fails",
                    queue.queue_name
                );
            }
            FetchMode::ReadWithPoll
            | FetchMode::ReadGroupedWithPoll
            | FetchMode::ReadGroupedRoundRobinWithPoll
            | FetchMode::ReadGroupedHeadWithPoll => {
                if queue.max_poll_seconds <= 0 || queue.max_poll_seconds > 60 {
                    return Err(ConfigValidationError::InvalidBrokerConfig {
                        broker_name: "queue_config".to_string(),
                        reason: format!(
                            "Queue '{}' has invalid max_poll_seconds: {} (must be between 1 and 60)",
                            queue.queue_name, queue.max_poll_seconds
                        ),
                    });
                }

                if queue.poll_interval_ms <= 0 || queue.poll_interval_ms > 1000 {
                    return Err(ConfigValidationError::InvalidBrokerConfig {
                        broker_name: "queue_config".to_string(),
                        reason: format!(
                            "Queue '{}' has invalid poll_interval_ms: {} (must be between 1 and 1000)",
                            queue.queue_name, queue.poll_interval_ms
                        ),
                    });
                }
            }
            _ => {}
        }

        // Warn if grouped/FIFO ordering is combined with parallelism > 1. Per-group order is
        // only preserved because PGMQ's visibility timeout keeps a group invisible to other
        // readers while one worker holds it; combined with at-least-once redelivery, strict
        // global ordering across workers is not guaranteed.
        let is_grouped = matches!(
            queue.fetch_mode,
            FetchMode::ReadGrouped
                | FetchMode::ReadGroupedWithPoll
                | FetchMode::ReadGroupedRoundRobin
                | FetchMode::ReadGroupedRoundRobinWithPoll
                | FetchMode::ReadGroupedHead
                | FetchMode::ReadGroupedHeadWithPoll
        );
        if is_grouped && queue.parallelism > 1 {
            tracing::warn!(
                "Queue '{}' uses a grouped/FIFO fetch mode with parallelism={}. \
                 Per-group FIFO ordering is preserved per worker, but strict ordering can \
                 still be affected by at-least-once redelivery. Use parallelism=1 if you \
                 require strict ordering.",
                queue.queue_name,
                queue.parallelism
            );
        }

        // Warn if archive_messages is set with Pop mode (messages are already deleted)
        if matches!(queue.fetch_mode, FetchMode::Pop) && queue.archive_messages {
            tracing::warn!(
                "Queue '{}' has archive_messages=true with fetch_mode=pop. \
                 Pop mode deletes messages immediately, archiving will have no effect.",
                queue.queue_name
            );
        }

        Ok(())
    }

    fn validate_metrics_config(&self) -> Result<(), ConfigValidationError> {
        if self.metrics.port == 0 || self.metrics.port < 1024 {
            return Err(ConfigValidationError::InvalidMetricsConfig {
                reason: format!(
                    "Invalid metrics port: {} (must be >= 1024)",
                    self.metrics.port
                ),
            });
        }

        if self.metrics.bind_address.trim().is_empty() {
            return Err(ConfigValidationError::InvalidMetricsConfig {
                reason: "Metrics bind_address cannot be empty".to_string(),
            });
        }

        Ok(())
    }

    fn validate_cross_references(&self) -> Result<(), ConfigValidationError> {
        for queue in &self.queues {
            if let Some(broker_name) = queue.effective_broker_name(self) {
                let Some(broker) = self.brokers.get(broker_name) else {
                    return Err(ConfigValidationError::UnknownBroker {
                        queue_name: queue.queue_name.clone(),
                        broker_name: broker_name.to_string(),
                    });
                };

                if let BrokerConfig::RabbitMQ(rabbitmq) = broker {
                    let visibility_timeout_ms =
                        u64::try_from(queue.visibility_timeout_seconds).unwrap_or_default() * 1_000;
                    if visibility_timeout_ms <= rabbitmq.ack_timeout_ms {
                        warn!(
                            queue_name = %queue.queue_name,
                            broker_name,
                            visibility_timeout_ms,
                            ack_timeout_ms = rabbitmq.ack_timeout_ms,
                            "Queue visibility timeout is not longer than the RabbitMQ acknowledgement timeout; concurrent workers may redeliver messages before the first attempt finishes"
                        );
                    }
                }
            } else {
                return Err(ConfigValidationError::NoBrokerAvailable {
                    queue_name: queue.queue_name.clone(),
                });
            }
        }

        Ok(())
    }

    /// Validate configuration and provide user-friendly error messages
    pub fn validate_with_suggestions(&self) -> Result<(), String> {
        match self.validate() {
            Ok(()) => Ok(()),
            Err(e) => {
                let suggestion = match &e {
                    ConfigValidationError::NoQueues => {
                        "Add at least one queue configuration under [[queues]]"
                    }
                    ConfigValidationError::NoBrokers => {
                        "Add at least one broker configuration under [brokers]"
                    }
                    ConfigValidationError::InvalidConnectionUrl => {
                        "Use format: postgres://username:password@host:port/database \
                         (in the [pgmq] section or via PGMQ_RELAY_CONNECTION_URL)"
                    }
                    ConfigValidationError::InvalidMaxConnections { max_connections } => {
                        &format!("Set max_connections between 1-100, got {}", max_connections)
                    }
                    ConfigValidationError::InvalidBatchSize { .. } => {
                        "Set batch_size between 1-1000 for optimal performance"
                    }
                    ConfigValidationError::InvalidPollInterval { .. } => {
                        "Set poll_interval between 10ms-30s (e.g., '250ms', '1s')"
                    }
                    _ => "Check configuration documentation for valid values",
                };

                Err(format!("{}\nSuggestion: {}", e, suggestion))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn create_minimal_valid_config() -> Config {
        let mut brokers = HashMap::new();
        brokers.insert(
            "test_kafka".to_string(),
            BrokerConfig::Kafka(crate::brokers::kafka::KafkaConfig {
                bootstrap_servers: "localhost:9092".to_string(),
                security_protocol: None,
                sasl_mechanism: None,
                sasl_username: None,
                sasl_password: None,
                ssl_ca_location: None,
                ssl_certificate_location: None,
                ssl_key_location: None,
                transactions: crate::brokers::kafka::KafkaTransactionConfig::default(),
                additional_config: HashMap::new(),
            }),
        );

        Config {
            pgmq: PgmqConfig {
                connection_url: "postgres://user:pass@localhost:5432/db".to_string(),
                max_connections: 10,
            },
            brokers,
            default_broker: Some("test_kafka".to_string()),
            broker_name: None,
            queues: vec![QueueConfig {
                queue_name: "test_queue".to_string(),
                destination_topic: None,
                message_transformation: None,
                fetch_mode: FetchMode::Regular,
                max_poll_seconds: 5,
                poll_interval_ms: 100,
                key_field: "message_id".to_string(),
                archive_messages: false,
                dead_letter_queue: None,
                parallelism: 1,
                poll_interval: Duration::from_millis(250),
                batch_size: 10,
                visibility_timeout_seconds: 30,
                broker_name: None,
            }],
            metrics: MetricsConfig::default(),
        }
    }

    #[test]
    fn test_grouped_mode_with_parallelism_warns_but_is_valid() {
        let mut config = create_minimal_valid_config();
        config.queues[0].fetch_mode = FetchMode::ReadGrouped;
        config.queues[0].parallelism = 4;
        // Validation should still pass (warning only, not a hard error).
        assert!(config.validate().is_ok());
    }

    #[test]
    fn test_valid_config_passes() {
        let config = create_minimal_valid_config();
        assert!(config.validate().is_ok());
    }

    #[test]
    fn test_empty_queues_fails() {
        let mut config = create_minimal_valid_config();
        config.queues.clear();

        match config.validate() {
            Err(ConfigValidationError::NoQueues) => (),
            _ => panic!("Expected NoQueues error"),
        }
    }

    #[test]
    fn test_invalid_connection_url_fails() {
        let mut config = create_minimal_valid_config();
        config.pgmq.connection_url = "invalid://url".to_string();

        match config.validate() {
            Err(ConfigValidationError::InvalidConnectionUrl) => (),
            _ => panic!("Expected InvalidConnectionUrl error"),
        }
    }

    #[test]
    fn test_pop_mode_without_dead_letter_queue_fails() {
        let mut config = create_minimal_valid_config();
        config.queues[0].fetch_mode = FetchMode::Pop;
        config.queues[0].dead_letter_queue = None;

        match config.validate() {
            Err(ConfigValidationError::PopModeRequiresDeadLetterQueue { queue_name }) => {
                assert_eq!(queue_name, "test_queue");
            }
            other => panic!(
                "Expected PopModeRequiresDeadLetterQueue error, got {:?}",
                other
            ),
        }
    }

    #[test]
    fn test_pop_mode_with_dead_letter_queue_passes() {
        let mut config = create_minimal_valid_config();
        config.queues[0].fetch_mode = FetchMode::Pop;
        config.queues[0].dead_letter_queue = Some("test_queue_dlq".to_string());

        assert!(config.validate().is_ok());
    }

    #[test]
    fn dead_letter_routes_reject_self_reference() {
        let mut config = create_minimal_valid_config();
        config.queues[0].dead_letter_queue = Some(config.queues[0].queue_name.clone());
        assert!(matches!(
            config.validate(),
            Err(ConfigValidationError::DeadLetterCycle { .. })
        ));
    }

    #[test]
    fn dead_letter_routes_allow_chains_but_reject_cycles() {
        let mut config = create_minimal_valid_config();
        let mut retry = config.queues[0].clone();
        retry.queue_name = "retry".into();
        retry.dead_letter_queue = Some("quarantine".into());
        config.queues[0].dead_letter_queue = Some(retry.queue_name.clone());
        config.queues.push(retry);
        config.validate().unwrap();

        config.queues[1].dead_letter_queue = Some(config.queues[0].queue_name.clone());
        assert!(matches!(
            config.validate(),
            Err(ConfigValidationError::DeadLetterCycle { .. })
        ));
    }

    #[test]
    fn test_invalid_dead_letter_queue_name_fails() {
        let mut config = create_minimal_valid_config();
        config.queues[0].dead_letter_queue = Some("bad name; drop table".to_string());

        match config.validate() {
            Err(ConfigValidationError::InvalidQueueName { .. }) => (),
            other => panic!("Expected InvalidQueueName error, got {:?}", other),
        }
    }

    #[test]
    fn test_connection_url_env_override_wins_over_file() {
        let config_toml = r#"
            default_broker = "kafka"

            [pgmq]
            connection_url = "postgres://file-user:file-pass@filehost:5432/db"

            [brokers.kafka]
            type = "kafka"
            bootstrap_servers = "localhost:9092"

            [[queues]]
            queue_name = "outbox"
        "#;

        let file = tempfile::NamedTempFile::new().expect("temp file");
        std::fs::write(file.path(), config_toml).expect("write config");

        std::env::set_var(
            CONNECTION_URL_ENV_VAR,
            "postgres://env-user:env-pass@envhost:5432/db",
        );
        let result = Config::from_file(file.path().to_str().expect("utf-8 path"));
        std::env::remove_var(CONNECTION_URL_ENV_VAR);

        let config = result.expect("config should load");
        assert_eq!(
            config.pgmq.connection_url,
            "postgres://env-user:env-pass@envhost:5432/db"
        );
    }

    #[test]
    fn test_config_with_suggestions() {
        let mut config = create_minimal_valid_config();
        config.queues.clear();

        let result = config.validate_with_suggestions();
        assert!(result.is_err());
        assert!(result
            .unwrap_err()
            .contains("Add at least one queue configuration"));
    }
}
