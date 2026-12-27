// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright contributors to the vLLM project

//! Unified boundary for consuming an engine's KV event batches.
//!
//! The pre-boundary relay skipped undecodable batches and retried failed
//! reads without aborting; this boundary turns that into one well-defined
//! consumer contract with three opt-in behaviours:
//!   * idempotent consumption (drop batches whose sequence was already seen,
//!     because the relay's broadcast replay can resurface them),
//!   * gap tracking (record skipped sequences so delivery gaps are visible),
//!   * failure isolation (a read error is logged and retried rather than
//!     terminating the consumer).
//!
//! All options default to the pre-boundary behaviour, so enabling the
//! boundary never changes default consumption semantics.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use tokio::sync::broadcast;
use tracing::warn;
use thiserror_ext::AsReport as _;

use crate::error::{Error, Result};
use crate::kv_events::SequencedKvEventBatch;
use crate::protocol::kv_events::KvEventBatch;

/// Per-consumer configuration for the unified KV-event consumer boundary.
///
/// All fields default to the pre-boundary behaviour, so the boundary is
/// opt-in: constructing it with this default is equivalent to the old relay.
#[derive(Debug, Clone, PartialEq)]
pub struct KvEventConsumerConfig {
    /// Drop a batch whose sequence was already consumed instead of forwarding
    /// it again (broadcast replay may resurface batches a behind subscriber
    /// already saw).
    pub idempotent: bool,
    /// Record skipped sequences as gaps so delivery gaps (sequence
    /// continuity breaks) are observable instead of silently lost.
    pub track_gaps: bool,
    /// Pause after a failed read before retrying, when read failures are
    /// isolated (the consumer keeps running and cannot abort).
    pub retry_delay: Duration,
}

impl Default for KvEventConsumerConfig {
    fn default() -> Self {
        Self {
            idempotent: false,
            track_gaps: false,
            // Keep the original relay backoff.
            retry_delay: Duration::from_secs(1),
        }
    }
}

/// Reads a sequence of KV event batches from an engine's publisher.
pub trait KvEventReader {
    /// The next batch the reader delivers, with its published sequence number.
    ///
    /// `Err` signals a transient read failure (connection down, etc.); the
    /// consumer isolates it and does not abort.
    async fn next(&mut self) -> Result<(u64, Bytes), Error>;
}

/// Sequences accepted by the consumer and tracked for reporting.
pub struct KvEventConsumptionReport {
    pub consumed: Vec<u64>,
    pub gaps: Vec<u64>,
    pub forwarded: usize,
}

pub struct KvEventConsumer {
    reader: KvEventReader,
    config: KvEventConsumerConfig,
    seen: BTreeSet<u64>,
    last_sequence: Option<u64>,
    gaps: Vec<u64>,
}

impl KvEventConsumer {
    pub fn new(reader: KvEventReader, config: KvEventConsumerConfig) -> Self {
        Self {
            reader,
            config,
            seen: BTreeSet::new(),
            last_sequence: None,
            gaps: Vec::new(),
        }
    }

    pub async fn consume(mut self, live: broadcast::Sender) -> Result<KvEventConsumptionReport> {
        let mut report = KvEventConsumptionReport {
            consumed: Vec::new(),
            gaps: Vec::new(),
            forwarded: 0,
        };
        loop {
            let (sequence_number, payload) = match self.reader.next().await {
                Ok(published) => published,
                Err(error) => {
                    // Failure isolation: log and backoff; never abort the
                    // consumer task.
                    warn!(
                        error = %error.as_report(),
                        "failed to read KV events; isolating and retrying"
                    );
                    tokio::time::sleep(self.config.retry_delay).await;
                    continue;
                }
            };
            if live.receiver_count() == 0 {
                continue;
            }
            let batch = match KvEventBatch::decode(&payload) {
                Ok(batch) => batch,
                Err(error) => {
                    if self.config.track_gaps {
                        self.record_gap(sequence_number);
                    }
                    warn!(
                        sequence_number,
                        error = %error.as_report(),
                        "dropping undecodable KV event batch (gap)"
                    );
                    continue;
                }
            };
            if self.accept(sequence_number, &batch) {
                report.forwarded += 1;
                report.consumed.push(sequence_number);
                let _ = live.send(Arc::new(SequencedKvEventBatch {
                    sequence_number,
                    batch,
                }));
            }
        }
        Ok(report)
    }

    /// Whether the batch should be consumed and forwarded.
    fn accept(&mut self, sequence_number: u64, batch: &KvEventBatch) -> bool {
        if self.config.idempotent && self.seen.contains(&sequence_number) {
            return false;
        }
        self.mark_consumed(sequence_number);
        true
    }

    fn mark_consumed(&mut self, sequence_number: u64) {
        self.seen.insert(sequence_number);
        if let Some(last) = self.last_sequence {
            if sequence_number < last {
                // Out-of-order batch: a gap (sequence continuity reset).
                if self.config.track_gaps {
                    self.record_gap(sequence_number);
                }
                return;
            }
        }
        self.last_sequence = Some(sequence_number);
    }

    fn record_gap(&mut self, sequence_number: u64) {
        if !self.gaps.contains(&sequence_number) {
            self.gaps.push(sequence_number);
            self.gaps.sort_unstable();
            self.gaps.dedup();
        }
    }

    pub fn consumed_sequences(&self) -> Vec<u64> {
        self.seen.iter().copied().collect()
    }

    pub fn gaps(&self) -> Vec<u64> {
        self.gaps.clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const BATCH_VECTOR: &str = include_str!("../../tests/kv_event_batch_vector.json");

    #[derive(serde::Deserialize)]
    struct BatchVector {
        msgpack_hex: String,
    }

    fn batch_payload() -> Bytes {
        let vector: BatchVector = serde_json::from_str(BATCH_VECTOR).unwrap();
        Bytes::from(hex::decode(vector.msgpack_hex).unwrap())
    }

    enum FakeItem {
        Batch(u64, Bytes),
        Error,
    }

    struct FakeReader {
        items: std::vec::IntoIter<FakeItem>,
    }

    impl FakeReader {
        fn new(items: Vec<FakeItem>) -> Self {
            Self {
                items: items.into_iter(),
            }
        }
    }

    impl KvEventReader for FakeReader {
        async fn next(&mut self) -> Result<(u64, Bytes), Error> {
            match self.items.next() {
                Some(FakeItem::Batch(seq, payload)) => Ok((seq, payload)),
                Some(FakeItem::Error) => Err(Error::Io {
                    context: "fake connect down".to_string(),
                    source: std::io::Error::other("transient read failure"),
                }),
                None => Err(Error::Io {
                    context: "reader exhausted".to_string(),
                    source: std::io::Error::other("connection closed"),
                }),
            }
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn idempotent_consumer_drops_replay_resurfaces_batches() {
        let payload = batch_payload();
        let mut reader = FakeReader::new(vec![
            FakeItem::Batch(1, payload.clone()),
            FakeItem::Batch(2, payload.clone()),
            FakeItem::Batch(3, payload.clone()),
            FakeItem::Batch(2, payload.clone()), // broadcast replay resurfaces seq 2
            FakeItem::Batch(3, payload.clone()), // broadcast replay resurfaces seq 3
        ]);
        let (live_tx, _live_rx) = broadcast::channel(1024);
        let report = KvEventConsumer::new(
            reader,
            KvEventConsumerConfig {
                idempotent: true,
                track_gaps: false,
                retry_delay: Duration::from_millis(1),
            },
        )
        .consume(live_tx)
        .await
        .unwrap();
        assert_eq!(report.forwarded, 3);
        assert_eq!(report.consumed, vec![1, 2, 3]);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn gap_tracking_records_undecodable_gap() {
        let payload = batch_payload();
        let mut reader = FakeReader::new(vec![
            FakeItem::Batch(1, payload.clone()),
            FakeItem::Batch(2, Bytes::from_static(b"not-a-kv-batch")), // undecodable -> gap
        ]);
        let (live_tx, _live_rx) = broadcast::channel(1024);
        let report = KvEventConsumer::new(
            reader,
            KvEventConsumerConfig {
                idempotent: false,
                track_gaps: true,
                retry_delay: Duration::from_millis(1),
            },
        )
        .consume(live_tx)
        .await
        .unwrap();
        assert_eq!(report.gaps, vec![2]);
        assert_eq!(report.forwarded, 1);
        assert_eq!(report.consumed, vec![1]);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn failure_isolation_does_not_abort_consumer() {
        let payload = batch_payload();
        let mut reader = FakeReader::new(vec![
            FakeItem::Batch(1, payload.clone()),
            FakeItem::Error,
            FakeItem::Batch(2, payload.clone()),
        ]);
        let (live_tx, _live_rx) = broadcast::channel(1024);
        let report = KvEventConsumer::new(
            reader,
            KvEventConsumerConfig {
                idempotent: false,
                track_gaps: false,
                retry_delay: Duration::from_millis(1),
            },
        )
        .consume(live_tx)
        .await
        .unwrap();
        assert_eq!(report.consumed, vec![1, 2]);
        assert_eq!(report.forwarded, 2);
    }
}
