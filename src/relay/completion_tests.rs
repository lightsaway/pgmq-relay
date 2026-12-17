use super::*;
use crate::broker::{RelayMessage, SendResult};
use crate::config::QueueConfig;
use crate::pgmq_client::{PgmqMessageWithHeaders, QueueMessages};
use async_trait::async_trait;

struct PartialBroker;

#[async_trait]
impl MessageBroker for PartialBroker {
    async fn send_batch(
        &self,
        _: &str,
        messages: &[RelayMessage],
    ) -> Result<SendResult, RelayError> {
        assert_eq!(messages.len(), 2);
        Ok(SendResult {
            successful_message_ids: vec![2],
            failed_messages: vec![(1, "rejected".into())],
        })
    }

    async fn health_check(&self) -> Result<(), RelayError> {
        Ok(())
    }
}

struct FailingCompletion;

#[async_trait]
impl PgmqClient for FailingCompletion {
    fn is_ready_to_process(&self) -> bool {
        true
    }

    async fn poll_queue(
        &self,
        queue: &QueueConfig,
        _: i32,
        _: i32,
    ) -> Result<QueueMessages, RelayError> {
        let now = chrono::Utc::now();
        Ok(QueueMessages {
            queue_name: queue.queue_name.clone(),
            messages: (1..=2)
                .map(|msg_id| PgmqMessageWithHeaders {
                    msg_id,
                    message: serde_json::json!({"id":msg_id}),
                    headers: None,
                    vt: now,
                    enqueued_at: now,
                    read_ct: 1,
                })
                .collect(),
        })
    }

    async fn complete_queue_messages(
        &self,
        batch: &QueueMessages,
        _: &QueueConfig,
    ) -> Result<(), RelayError> {
        assert_eq!(batch.messages.len(), 1);
        assert_eq!(batch.messages[0].msg_id, 2);
        Err(RelayError::PgmqOperation("delete failed".into()))
    }

    async fn delete_messages(&self, _: &QueueMessages) -> Result<(), RelayError> {
        unreachable!()
    }
    async fn archive_messages(&self, _: &QueueMessages) -> Result<(), RelayError> {
        unreachable!()
    }
    async fn send_to_dead_letter(
        &self,
        _: &str,
        _: &str,
        _: &PgmqMessageWithHeaders,
        _: &str,
    ) -> Result<(), RelayError> {
        unreachable!()
    }
    async fn queue_exists(&self, _: &str) -> Result<bool, RelayError> {
        Ok(true)
    }
}

#[tokio::test]
async fn only_acknowledged_rows_are_completed_and_completion_errors_reach_worker_loop() {
    let worker = RelayWorker {
        worker_config: toml::from_str(
            r#"
            name = "outbox-worker"
            broker_name = "test"
            [queue]
            queue_name = "outbox"
            fetch_mode = "regular"
        "#,
        )
        .unwrap(),
        pgmq_client: Arc::new(FailingCompletion),
        broker: Arc::new(PartialBroker),
        broker_type: "test".into(),
        shutdown_rx: watch::channel(false).1,
        metrics_service: metrics::test_metrics_service(),
    };
    assert!(
        matches!(worker.process_messages().await, Err(RelayError::PgmqOperation(reason)) if reason == "delete failed")
    );
}
