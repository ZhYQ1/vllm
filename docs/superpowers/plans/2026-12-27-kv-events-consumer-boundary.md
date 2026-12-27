# KV Events Consumer Boundary Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Implement the unified KV-event consumer boundary for the Rust engine-core client (#78236): gap handling, failure isolation, and idempotent consumption, opt-in via a config that defaults to the current relay behaviour.

**Architecture:** A small `KvEventConsumer` lives in the `kv_events` module and wraps the current ZMQ subscriber reader. It enforces three opt-in behaviours on top of the existing per-batch skip/backoff logic: (1) idempotent consumption (drop batches whose sequence was already seen, because the relay's broadcast replay can resurface them), (2) gap tracking (record skipped sequences so delivery gaps are visible), and (3) failure isolation (a read error is logged and retried rather than aborting the consumer). The relay's `follow` task becomes a thin forwarder that constructs the consumer with the configured boundary. All options default to the pre-boundary behaviour, so enabling the boundary never changes default consumption semantics.

**Tech Stack:** Rust (edition 2024), tokio, zeromq, msgpack (`rmp-serde`/`rmpv`), parking as a normal dep is not used; `bytes`, `serde`, `serde_json`, `hex`. Crate `vllm-engine-core-client` (package `vllm-engine-core-client`).

**Spec:** the issue body at `https://github.com/vllm-project/vllm/issues/78236` (title `[Bugfix][KV Events] Unify event consumer boundary: gap handling, failure isolation, idempotent consumption`); the existing consumer is `rust/src/engine-core-client/src/kv_events.rs` and the events protocol is `rust/src/engine-core-client/src/protocol/kv_events.rs`.

## Global Constraints

- Repo root: `D:/Projects/vllm-main/vllm-main`; Rust workspace at `rust/`; crate under `rust/src/engine-core-client/`.
- Default behaviour must be preserved: with `KvEventConsumerConfig::default()`, the boundary is equivalent to the old relay (same skip-on-undecodable, warn+backoff-on-read-error, forward-to-broadcast semantics).
- No GPU synchronisation and no change to the core Python runtime path. This is a Rust client-only change.
- New tests must not require a live ZMQ publisher: they use a fake `KvEventReader`.
- Follow repo conventions: SPDX headers on new files, workspace dependency usage, crate `[lints]`.
- Each task commits its own self-contained change.

---

### Task 1: Add the KV event consumer boundary (config, reader trait, consumer) + tests

**Files:**
- Create: `rust/src/engine-core-client/src/kv_events/consumer.rs`
- Modify: `rust/src/engine-core-client/src/kv_events.rs` (add `pub mod consumer;`, add `impl KvEventReader for KvEventSubscriber`, rename `KvEventSubscriber::next` -> `read_batch`)
- Test: `rust/src/engine-core-client/src/kv_events/consumer.rs` (inline `#[cfg(test)] mod tests`)

**Interfaces (produced by this task):**
- `pub struct KvEventConsumerConfig` with public fields `idempotent: bool`, `track_gaps: bool`, `retry_delay: Duration`, and `impl Default` (idempotent=false, track_gaps=false, retry_delay=1s).
- `pub trait KvEventReader { async fn next(&mut self) -> Result<(u64, Bytes), Error>; }`
- `pub struct KvEventConsumer { reader: KvEventReader, config: KvEventConsumerConfig, seen: BTreeSet<u64>, last_sequence: Option<u64>, gaps: Vec<u64> }`
- `impl KvEventConsumer { pub fn new(reader: KvEventReader, config: KvEventConsumerConfig) -> Self; pub async fn consume(mut self, live: broadcast::Sender) -> Result<KvEventConsumptionReport>; fn accept(&mut self, sequence: u64, batch: &KvEventBatch) -> bool; fn mark_consumed(&mut self, sequence: u64); fn record_gap(&mut self, sequence: u64); pub fn consumed_sequences(&self) -> Vec<u64>; pub fn gaps(&self) -> Vec<u64>; }`
- `pub struct KvEventConsumptionReport { pub consumed: Vec<u64>, pub gaps: Vec<u64>, pub forwarded: usize }` (derives `Debug, Clone, PartialEq`)
- `impl KvEventReader for KvEventSubscriber` (delegates `next` to the renamed `read_batch`).

- [ ] **Step 1: Write the failing tests**

In `consumer.rs`, add a `#[cfg(test)] mod tests` with a `FakeReader` implementing `KvEventReader` over a `Vec<FakeItem>` where `enum FakeItem { Batch(u64, Bytes), Error }`. Include three tests:

```rust
// helpers
const BATCH_VECTOR: &str = include_str!("../../tests/kv_event_batch_vector.json");

#[derive(serde::Deserialize)]
struct BatchVector { msgpack_hex: String }

fn batch_payload() -> Bytes {
    let vector: BatchVector = serde_json::from_str(BATCH_VECTOR).unwrap();
    Bytes::from(hex::decode(vector.msgpack_hex).unwrap())
}

struct FakeReader { items: std::vec::IntoIter<FakeItem> }
impl FakeReader {
    fn new(items: Vec<FakeItem>) -> Self { Self { items: items.into_iter() } }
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
        KvEventConsumerConfig { idempotent: true, track_gaps: false, retry_delay: Duration::from_millis(1) },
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
        KvEventConsumerConfig { idempotent: false, track_gaps: true, retry_delay: Duration::from_millis(1) },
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
        KvEventConsumerConfig { idempotent: false, track_gaps: false, retry_delay: Duration::from_millis(1) },
    )
    .consume(live_tx)
    .await
    .unwrap();
    assert_eq!(report.consumed, vec![1, 2]);
    assert_eq!(report.forwarded, 2);
}
```

- [ ] **Step 2: Run tests to confirm they fail**

Run: `cargo test -p vllm-engine-core-client --lib kv_events::consumer` (from `rust/`).
Expected: compile failure with `consumer` undefined (boundary not yet created).

- [ ] **Step 3: Implement the consumer boundary**

Create `rust/src/engine-core-client/src/kv_events/consumer.rs` with the full content below. It must contain:

```rust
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
                    warn!(error = %error.as_report(), "failed to read KV events; isolating and retrying");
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
```

Add to the top of `consumer.rs` the imports used above (`use tokio::time;` if not already: use fully-qualified `tokio::time::sleep`), and ensure `use tracing::warn;` and `use tokio::sync::broadcast;` and `use std::sync::Arc;` and `use std::collections::BTreeSet;`.

Then add the `#[cfg(test)] mod tests` shown in Step 1 (the fake-reader tests and helpers above).

- [ ] **Step 4: Wire the reader trait into the existing subscriber and rename its `next`**

In `rust/src/engine-core-client/src/kv_events.rs`:
1. Add `pub mod consumer;` after the existing module doc/imports.
2. Rename `KvEventSubscriber::next` to `KvEventSubscriber::read_batch` (same signature `async fn read_batch(&mut self) -> Result<(u64, Bytes)>`).
3. Add:
```rust
use crate::kv_events::consumer::KvEventReader;

impl KvEventReader for KvEventSubscriber {
    async fn next(&mut self) -> Result<(u64, Bytes), Error> {
        self.read_batch().await
    }
}
```
(Place the import at the top with the other `use crate::...` lines, and `Error`/`Result`/`Bytes` are already imported in kv_events.rs.)

- [ ] **Step 5: Run the tests and confirm they pass**

Run: `cargo test -p vllm-engine-core-client --lib kv_events::consumer` (from `rust/`).
Expected: all three consumer tests PASS.

- [ ] **Step 6: Commit**

```bash
git add rust/src/engine-core-client/src/kv_events/consumer.rs rust/src/engine-core-client/src/kv_events.rs
git commit -m "feat(kv-events): add opt-in consumer boundary with idempotency, gap tracking, failure isolation"
```

---

### Task 2: Wire the boundary into the relay and apply the default config

**Files:**
- Modify: `rust/src/engine-core-client/src/kv_events.rs` (relay construction and `follow`)
- Modify: `rust/src/engine-core-client/src/client.rs` (relays construction)

**Interfaces:**
- Consumes: `KvEventConsumer`/`KvEventConsumerConfig`/`KvEventReader` from Task 1.
- Produces: default-behaviour wiring: `KvEventRelays::new(engines, consumer_config)` and `KvEventRelay::connect(publisher, config)`; `follow` constructs the consumer with the config and forwards accepted batches.

- [ ] **Step 1: Carry config through `KvEventRelays` and `KvEventRelay::connect`, and refactor `follow`**

In `rust/src/engine-core-client/src/kv_events.rs`:
1. Add `use crate::kv_events::consumer::{KvEventConsumer, KvEventConsumerConfig};`
2. Add a `consumer_config: KvEventConsumerConfig` field to the `KvEventRelays` struct, and change `new` to take it:
```rust
pub(crate) struct KvEventRelays {
    ranks: BTreeMap<u32, (Option<PublisherAddress>, OnceCell<KvEventRelay>)>,
    consumer_config: KvEventConsumerConfig,
}

pub(crate) fn new(engines: &[ConnectedEngine], consumer_config: KvEventConsumerConfig) -> Self {
    let ranks = engines
        .iter()
        .map(|engine| {
            let ready = &engine.ready_response;
            let publisher = PublisherAddress::of(ready.kv_events_config.as_ref());
            (ready.data_parallel_rank, (publisher, OnceCell::new()))
        })
        .collect();
    Self { ranks, consumer_config }
}
```
3. In `subscribe`, pass the config into the relay connect call:
```rust
let relay = relay
    .get_or_try_init(|| async {
        AbortOnDropHandle::new(runtime.spawn(KvEventRelay::connect(
            publisher.clone(),
            self.consumer_config.clone(),
        )))
        .await?
    })
    .await?;
```
4. Change `KvEventRelay::connect` to take the config and spawn `follow` with it:
```rust
async fn connect(publisher: PublisherAddress, config: KvEventConsumerConfig) -> Result<Self> {
    let subscriber = KvEventSubscriber::connect(&publisher.endpoint, &publisher.topic).await?;
    let (live, _) = broadcast::channel(LIVE_CAPACITY);
    let task = tokio::spawn(follow(subscriber, live.clone(), config));
    Ok(Self {
        live,
        task: AbortOnDropHandle::new(task),
    })
}
```
5. Replace `follow` with:
```rust
async fn follow(
    mut subscriber: KvEventSubscriber,
    live: broadcast::Sender,
    config: KvEventConsumerConfig,
) {
    let consumer = KvEventConsumer::new(subscriber, config);
    consumer.consume(live).await;
}
```

- [ ] **Step 2: Build the relays with the default config in the client**

In `rust/src/engine-core-client/src/client.rs`:
1. Update the import at line 21 to:
```rust
use crate::kv_events::{KvEventConsumerConfig, KvEventRelays, SequencedKvEventBatch};
```
2. Change the construction in `from_connected`:
```rust
let kv_event_relays = KvEventRelays::new(&connected.engines, KvEventConsumerConfig::default());
```

- [ ] **Step 3: Verify default behaviour is unchanged (build + existing tests)**

Run: `cargo check -p vllm-engine-core-client` (from `rust/`), then `cargo test -p vllm-engine-core-client --lib kv_events` (from `rust/`).
Expected: build succeeds and the kv_events tests (including the protocol decode test and the consumer tests) pass. Default boundary equals the old relay; no new behaviour is triggered.

- [ ] **Step 4: Commit**

```bash
git add rust/src/engine-core-client/src/kv_events.rs rust/src/engine-core-client/src/client.rs
git commit -m "feat(kv-events): wire consumer boundary into the relay with default (current) behaviour"
```

---

## Self-Review

- Spec coverage: the issue's three contract points (gap handling, failure isolation, idempotent consumption) map to Task 1 (`gap` tracking + undecodable-gap skip, failure isolation via the isolated read-error path, idempotent consumption via `accept`/`seen`); the "default path equivalent, otherwise opt-in via switch" maps to `KvEventConsumerConfig::default()` in Task 2. The consumer wiring maps to the consumer/relay/follow refactor.
- Placeholder scan: no TBD/TODO; all code and test bodies are given.
- Type consistency: `KvEventConsumerConfig`, `KvEventReader`, `KvEventConsumer`, `KvEventConsumptionReport`, `KvEventRelays` signatures are consistent across Task 1 and Task 2. `follow`/`consume` use the same `KvEventConsumerConfig` fields.
- Verification: Task 1 tests are self-contained (fake reader); Task 2 runs the crate build and existing kv_events tests to confirm no regression under default config.
