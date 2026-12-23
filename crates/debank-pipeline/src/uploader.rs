//! Uploads spooled blocks to S3 and announces them on Kafka in production
//! order, like the Go pipeline `PushProcessor` and the `etl` of
//! background-tracer. Without Kafka the blocks are only uploaded.
//!
//! Blocks replaced by a fork are marked in their validation objects.
//!
//! A backup writer runs next to the leader: it uploads what is missing and
//! never announces. Its pivot chain may differ from the leader's for a while,
//! so it doesn't decide which block of a height is canonical: it creates
//! validation objects marked as forks, and the leader clears the mark of the
//! blocks it announces.

use crate::{
    chain::{
        merge, AnnouncedChain, BlockChangeNotification, BlockContext, Plan,
    },
    spool::{Spool, SpoolEntry, SpoolRecord},
};
use aws_sdk_s3::{primitives::ByteStream, Client as S3Client};
use cfx_rpc_eth_types::debank::BlockValidation;
use cfx_types::H256;
use flate2::{read::GzDecoder, write::GzEncoder, Compression};
use log::{error, info, warn};
use metrics::{
    Counter, CounterUsize, ExpDecaySample, Gauge, GaugeUsize, Histogram, Info,
    Metric, DEFAULT_REGISTRY,
};
use parking_lot::Mutex;
use rdkafka::{
    consumer::{BaseConsumer, Consumer},
    producer::{FutureProducer, FutureRecord},
    ClientConfig, Message, Offset, TopicPartitionList,
};
use std::{
    collections::{BTreeMap, HashSet},
    fs,
    future::Future,
    io::{ErrorKind, Read, Write},
    sync::Arc,
    time::{Duration, Instant},
};

/// Blocks uploaded concurrently before they are announced.
const BATCH: usize = 64;
const RETRY_DELAY: Duration = Duration::from_secs(1);
const IDLE_DELAY: Duration = Duration::from_millis(200);
/// The canonical chain of a node that doesn't announce, in the spool directory.
const CHAIN_FILE: &str = "chain.json";

#[derive(Debug, Clone)]
pub struct UploadConfig {
    pub region: String,
    pub nodex_bucket: String,
    pub chain_table_bucket: String,
    pub kafka: Option<KafkaConfig>,
    /// Upload without announcing, next to the leader. Needs `kafka` to resume
    /// from the blocks the leader announced.
    pub is_backup: bool,
}

#[derive(Debug, Clone)]
pub struct KafkaConfig {
    pub brokers: String,
    pub topic: String,
}

/// Metrics with the names of the Go pipeline and geth, which the alerts and the
/// dashboard of the writers of all chains are based on.
struct UploadMetrics {
    /// Number of the block of `block_time`.
    head_block: Arc<GaugeUsize>,
    /// Timestamp of the last announced block, or uploaded on a node that
    /// doesn't announce.
    block_time: Arc<GaugeUsize>,
    s3_upload_retry: Arc<CounterUsize>,
    // Durations in nanoseconds, including retries.
    validation_upload: Arc<ExpDecaySample>,
    block_file_upload: Arc<ExpDecaySample>,
    header_upload: Arc<ExpDecaySample>,
    state_diff_upload: Arc<ExpDecaySample>,
    block_push: Arc<ExpDecaySample>,
}

impl UploadMetrics {
    fn register(is_backup: bool) -> Self {
        if !is_backup {
            // The dashboard lists the nodes with this role.
            register_metric("pipeline_node_info", Info::new("role", "writer"));
        }
        let timer =
            |name| register_metric(name, ExpDecaySample::new(0.015, 1024));
        Self {
            head_block: register_metric(
                "chain_head_block",
                GaugeUsize::default(),
            ),
            block_time: register_metric(
                "pipeline_block_time",
                GaugeUsize::default(),
            ),
            s3_upload_retry: register_metric(
                "pipeline_s3_upload_retry",
                CounterUsize::default(),
            ),
            validation_upload: timer("pipeline_block_file_validation"),
            block_file_upload: timer("pipeline_block_file_upload"),
            header_upload: timer("pipeline_block_header_upload"),
            state_diff_upload: timer("pipeline_state_diff_upload"),
            block_push: timer("pipeline_block_push"),
        }
    }

    fn set_head(&self, chain: &AnnouncedChain) {
        if let Some(head) = chain.head() {
            self.head_block.update(head.block_number as usize);
            self.block_time.update(head.timestamp as usize);
        }
    }
}

/// Adds a metric to the registry directly: `GaugeUsize::register` and the like
/// return a no-op until the metrics are enabled, which the node does later.
fn register_metric<M: Metric + 'static>(name: &str, metric: M) -> Arc<M> {
    let metric = Arc::new(metric);
    DEFAULT_REGISTRY
        .write()
        .register(name.into(), metric.clone());
    metric
}

async fn timed<T>(timer: &ExpDecaySample, work: impl Future<Output = T>) -> T {
    let start = Instant::now();
    let result = work.await;
    timer.update_since(start);
    result
}

pub struct Uploader {
    spool: Arc<Spool>,
    chain: Arc<Mutex<AnnouncedChain>>,
    s3: S3Client,
    /// None if nothing is announced: on a backup, or without Kafka.
    producer: Option<FutureProducer>,
    config: UploadConfig,
    /// `<chain_id>` or `<chain_id>/<version>`.
    prefix: String,
    metrics: UploadMetrics,
}

impl Uploader {
    pub async fn new(
        spool: Arc<Spool>, chain: Arc<Mutex<AnnouncedChain>>,
        config: UploadConfig, prefix: String,
    ) -> Result<Self, String> {
        let aws = aws_config::defaults(aws_config::BehaviorVersion::latest())
            .region(aws_config::Region::new(config.region.clone()))
            .load()
            .await;
        let producer = match &config.kafka {
            Some(kafka) if !config.is_backup => Some(
                ClientConfig::new()
                    .set("bootstrap.servers", &kafka.brokers)
                    .set("message.timeout.ms", "10000")
                    .set("acks", "all")
                    .set("enable.idempotence", "true")
                    .create::<FutureProducer>()
                    .map_err(|e| format!("create kafka producer: {}", e))?,
            ),
            _ => None,
        };
        let metrics = UploadMetrics::register(config.is_backup);
        Ok(Self {
            spool,
            chain,
            s3: S3Client::new(&aws),
            producer,
            config,
            prefix,
            metrics,
        })
    }

    /// Restores the canonical chain from the last Kafka messages, or from the
    /// local file without Kafka.
    pub fn resume(&self, max_messages: i64) -> Result<(), String> {
        self.restore_chain(max_messages)?;
        self.metrics.set_head(&self.chain.lock());
        Ok(())
    }

    fn restore_chain(&self, max_messages: i64) -> Result<(), String> {
        let Some(kafka) = &self.config.kafka else {
            return self.load_chain();
        };
        let consumer: BaseConsumer = ClientConfig::new()
            .set("bootstrap.servers", &kafka.brokers)
            .set("group.id", format!("debank-pipeline-{}", self.prefix))
            .set("enable.auto.commit", "false")
            .set("enable.partition.eof", "true")
            .create()
            .map_err(|e| format!("create kafka consumer: {}", e))?;
        let partition = 0;
        let (low, high) = consumer
            .fetch_watermarks(&kafka.topic, partition, Duration::from_secs(10))
            .map_err(|e| format!("fetch kafka watermarks: {}", e))?;
        info!(
            "debank pipeline: kafka topic {} offsets {}..{}",
            kafka.topic, low, high
        );
        if high <= low {
            return Ok(());
        }
        let start = (high - max_messages).max(low);
        let mut tpl = TopicPartitionList::new();
        tpl.add_partition_offset(
            &kafka.topic,
            partition,
            Offset::Offset(start),
        )
        .map_err(|e| e.to_string())?;
        consumer.assign(&tpl).map_err(|e| e.to_string())?;

        let mut chain = self.chain.lock();
        let mut read = start;
        while read < high {
            match consumer.poll(Duration::from_secs(10)) {
                Some(Ok(msg)) => {
                    read = msg.offset() + 1;
                    let payload = msg.payload().unwrap_or_default();
                    let notification: BlockChangeNotification =
                        serde_json::from_slice(&gunzip(payload)?).map_err(
                            |e| format!("decode notification: {}", e),
                        )?;
                    chain.apply(&notification);
                }
                Some(Err(rdkafka::error::KafkaError::PartitionEOF(_))) => break,
                Some(Err(e)) => return Err(format!("read kafka: {}", e)),
                None => return Err("read kafka: timeout".into()),
            }
        }
        info!(
            "debank pipeline: resumed from kafka, head {:?}",
            chain.head()
        );
        Ok(())
    }

    fn load_chain(&self) -> Result<(), String> {
        let path = self.spool.dir().join(CHAIN_FILE);
        let data = match fs::read(&path) {
            Ok(data) => data,
            Err(e) if e.kind() == ErrorKind::NotFound => return Ok(()),
            Err(e) => return Err(format!("read {:?}: {}", path, e)),
        };
        let blocks: Vec<BlockContext> = serde_json::from_slice(&data)
            .map_err(|e| format!("decode {:?}: {}", path, e))?;
        let mut chain = self.chain.lock();
        for block in &blocks {
            chain.track(block);
        }
        info!("debank pipeline: resumed, head {:?}", chain.head());
        Ok(())
    }

    fn save_chain(&self) -> Result<(), String> {
        let path = self.spool.dir().join(CHAIN_FILE);
        let data = {
            let chain = self.chain.lock();
            serde_json::to_vec(&chain.blocks().collect::<Vec<_>>())
                .map_err(|e| e.to_string())?
        };
        self.spool
            .write_atomic(&path, &data)
            .map_err(|e| format!("write {:?}: {}", path, e))
    }

    pub async fn run(self) {
        loop {
            match self.run_batch().await {
                Ok(0) => tokio::time::sleep(IDLE_DELAY).await,
                Ok(_) => {}
                Err(e) => {
                    error!("debank pipeline: {}", e);
                    tokio::time::sleep(RETRY_DELAY * 10).await;
                }
            }
        }
    }

    /// Uploads and announces the next pending blocks, returns how many were
    /// handled.
    async fn run_batch(&self) -> Result<usize, String> {
        let entries: Vec<SpoolEntry> =
            self.spool.list()?.into_iter().take(BATCH).collect();
        if entries.is_empty() {
            return Ok(0);
        }

        // Plan on a copy in production order; the shared chain only moves
        // once the batch is uploaded and announced.
        let mut draft = self.chain.lock().clone();
        let mut planned: Vec<(SpoolEntry, SpoolRecord, bool)> = vec![];
        let mut notifications: Vec<BlockChangeNotification> = vec![];
        let mut gap = None;
        for entry in entries {
            let record = self.spool.read(&entry)?;
            let block = BlockContext::from(&record);
            let plan = if self.producer.is_some() {
                draft.plan(&block)
            } else {
                draft.plan_unannounced(&block)
            };
            let upload = match plan {
                Plan::Skip => false,
                Plan::Reupload => true,
                Plan::Announce(n) => {
                    draft.apply(&n);
                    merge(&mut notifications, n);
                    true
                }
                Plan::Gap(reason) => {
                    gap = Some(reason);
                    break;
                }
            };
            planned.push((entry, record, upload));
        }
        if planned.is_empty() {
            if let Some(reason) = gap {
                return self.drop_superseded(&draft, reason);
            }
        }

        let uploads: Vec<&SpoolRecord> = planned
            .iter()
            .filter(|(_, _, upload)| *upload)
            .map(|(_, record, _)| record)
            .collect();
        let with_diff = last_of_each_state_root(&uploads);
        let existing: HashSet<H256> = futures::future::join_all(
            uploads
                .iter()
                .zip(with_diff)
                .map(|(record, diff)| self.upload(record, diff)),
        )
        .await
        .into_iter()
        .zip(&uploads)
        .filter(|(stored, _)| !stored)
        .map(|(_, record)| record.hash)
        .collect();
        if !self.config.is_backup {
            futures::future::join_all(
                fork_marks(&notifications)
                    .into_iter()
                    // A validation object that was just created is not a fork.
                    .filter(|((_, hash), fork)| {
                        *fork || existing.contains(hash)
                    })
                    .map(|((number, hash), fork)| {
                        self.mark_fork(number, hash, fork)
                    }),
            )
            .await;
        }

        for notification in &notifications {
            if let Some(producer) = &self.producer {
                timed(
                    &self.metrics.block_push,
                    self.announce(producer, notification),
                )
                .await;
            }
            let mut chain = self.chain.lock();
            chain.apply(notification);
            self.metrics.set_head(&chain);
        }
        if self.config.kafka.is_none() && !notifications.is_empty() {
            self.save_chain()?;
        }
        for (entry, _, _) in &planned {
            self.spool.remove(entry)?;
        }
        if let Some((_, last, _)) = planned.last() {
            info!(
                "debank pipeline: {} {} blocks up to {} {:?}",
                if self.producer.is_some() {
                    "announced"
                } else {
                    "uploaded"
                },
                planned.len(),
                last.number,
                last.hash
            );
        }
        Ok(planned.len())
    }

    /// Removes the blocks at the front of the spool that cannot be announced
    /// when a later block can, see [`AnnouncedChain::superseded`]. They were
    /// never uploaded.
    fn drop_superseded(
        &self, chain: &AnnouncedChain, reason: String,
    ) -> Result<usize, String> {
        let entries = self.spool.list()?;
        let blocks = entries
            .iter()
            .map(|e| self.spool.read(e).map(|r| BlockContext::from(&r)));
        let Some(count) = chain.superseded(blocks)? else {
            return Err(format!("cannot announce block: {}", reason));
        };
        for entry in &entries[..count] {
            warn!(
                "debank pipeline: dropping block {} {:?}, its branch was \
                 replaced before it could be announced",
                entry.number, entry.hash
            );
            self.spool.remove(entry)?;
        }
        Ok(count)
    }

    /// Returns whether the validation object was created. An existing one is
    /// kept, since it may have been marked as a fork.
    async fn upload(&self, record: &SpoolRecord, with_diff: bool) -> bool {
        let id = format!("{:?}", record.hash);
        // The objects of the leader win.
        let (validation, condition) = if self.config.is_backup {
            (as_fork(&record.validation), PutIf::Absent)
        } else {
            (record.validation.clone(), PutIf::Always)
        };
        let metrics = &self.metrics;
        let mut puts = vec![
            timed(
                &metrics.validation_upload,
                self.put(
                    &self.config.chain_table_bucket,
                    self.validation_key(record.number, &record.hash),
                    &validation,
                    PutIf::Absent,
                ),
            ),
            timed(
                &metrics.block_file_upload,
                self.put(
                    &self.config.chain_table_bucket,
                    format!("{}/{}", self.prefix, id),
                    &record.block_file,
                    condition.clone(),
                ),
            ),
            timed(
                &metrics.header_upload,
                self.put(
                    &self.config.nodex_bucket,
                    format!("{}/{}/block", self.prefix, id),
                    &record.header,
                    condition.clone(),
                ),
            ),
        ];
        if with_diff {
            puts.push(timed(
                &metrics.state_diff_upload,
                self.put(
                    &self.config.nodex_bucket,
                    format!(
                        "{}/{:?}/stateDiff",
                        self.prefix, record.state_root
                    ),
                    &record.state_diff,
                    condition,
                ),
            ));
        }
        futures::future::join_all(puts).await[0]
    }

    fn validation_key(&self, number: u64, hash: &H256) -> String {
        format!("{}/{}/{:?}", self.prefix, number, hash)
    }

    /// Sets `is_fork` in the validation object of a block. The consistency
    /// checker does the same when it handles the announcement, this keeps the
    /// marks right without it.
    async fn mark_fork(&self, number: u64, hash: H256, is_fork: bool) {
        let bucket = &self.config.chain_table_bucket;
        let key = self.validation_key(number, &hash);
        loop {
            match self.try_mark_fork(bucket, &key, is_fork).await {
                Ok(true) => {
                    return info!(
                        "debank pipeline: block {} {:?} is_fork={}",
                        number, hash, is_fork
                    )
                }
                Ok(false) => return,
                Err(e) => {
                    warn!(
                        "debank pipeline: mark s3://{}/{} failed, retrying: {}",
                        bucket, key, e
                    );
                    tokio::time::sleep(RETRY_DELAY).await;
                }
            }
        }
    }

    /// Returns whether the mark changed.
    async fn try_mark_fork(
        &self, bucket: &str, key: &str, is_fork: bool,
    ) -> Result<bool, String> {
        let object =
            match self.s3.get_object().bucket(bucket).key(key).send().await {
                Ok(object) => object,
                Err(e)
                    if e.as_service_error()
                        .is_some_and(|e| e.is_no_such_key()) =>
                {
                    warn!(
                        "debank pipeline: no s3://{}/{} to mark",
                        bucket, key
                    );
                    return Ok(false);
                }
                Err(e) => return Err(format!("{:?}", e)),
            };
        let etag = object.e_tag().ok_or("no etag")?.to_string();
        let data = object.body.collect().await.map_err(|e| e.to_string())?;
        let Some(data) = with_fork_mark(&data.into_bytes(), is_fork)? else {
            return Ok(false);
        };
        // Read it again if the checker changed it in between.
        if self
            .put(bucket, key.to_string(), &data, PutIf::Matches(etag))
            .await
        {
            Ok(true)
        } else {
            Err("changed concurrently".into())
        }
    }

    /// Retries until the object is stored, or returns false if the condition
    /// does not hold.
    async fn put(
        &self, bucket: &str, key: String, data: &[u8], condition: PutIf,
    ) -> bool {
        loop {
            let mut req = self
                .s3
                .put_object()
                .bucket(bucket)
                .key(&key)
                .body(ByteStream::from(data.to_vec()));
            match &condition {
                PutIf::Always => {}
                PutIf::Absent => req = req.if_none_match("*"),
                PutIf::Matches(etag) => req = req.if_match(etag),
            }
            match req.send().await {
                Ok(_) => return true,
                Err(e)
                    if e.raw_response()
                        .is_some_and(|r| r.status().as_u16() == 412) =>
                {
                    return false
                }
                Err(e) => {
                    warn!(
                        "debank pipeline: put s3://{}/{} failed, retrying: {:?}",
                        bucket, key, e
                    );
                    self.metrics.s3_upload_retry.inc(1);
                    tokio::time::sleep(RETRY_DELAY).await;
                }
            }
        }
    }

    /// Retries until Kafka acknowledges the notification.
    async fn announce(
        &self, producer: &FutureProducer,
        notification: &BlockChangeNotification,
    ) {
        let payload =
            gzip(&serde_json::to_vec(notification).expect("serializable"));
        loop {
            let topic = &self.config.kafka.as_ref().expect("announcing").topic;
            let record =
                FutureRecord::to(topic).key("NewBlock").payload(&payload);
            match producer.send(record, Duration::from_secs(10)).await {
                Ok(_) => return,
                Err((e, _)) => {
                    warn!(
                        "debank pipeline: kafka send failed, retrying: {}",
                        e
                    );
                    tokio::time::sleep(RETRY_DELAY).await;
                }
            }
        }
    }
}

#[derive(Clone)]
enum PutIf {
    Always,
    Absent,
    Matches(String),
}

/// Which records upload their state diff. The object is named by the state
/// root, which blocks of two branches may share: only the last of them in
/// production order, the canonical one, may write it.
fn last_of_each_state_root(records: &[&SpoolRecord]) -> Vec<bool> {
    let mut seen = HashSet::new();
    let mut last: Vec<bool> = records
        .iter()
        .rev()
        .map(|r| {
            r.state_root != r.parent_state_root && seen.insert(r.state_root)
        })
        .collect();
    last.reverse();
    last
}

/// The final fork mark of every block in the notifications.
fn fork_marks(
    notifications: &[BlockChangeNotification],
) -> BTreeMap<(u64, H256), bool> {
    let mut marks = BTreeMap::new();
    for n in notifications {
        for (blocks, fork) in [(&n.drop_blocks, true), (&n.new_blocks, false)] {
            for b in blocks {
                marks.insert((b.block_number, b.hash), fork);
            }
        }
    }
    marks
}

/// The gzipped validation object a backup uploads, see the module docs.
fn as_fork(validation: &[u8]) -> Vec<u8> {
    with_fork_mark(validation, true)
        .expect("produced by this node")
        .unwrap_or_else(|| validation.to_vec())
}

/// The gzipped validation object with the mark, or none if it is set already.
fn with_fork_mark(
    data: &[u8], is_fork: bool,
) -> Result<Option<Vec<u8>>, String> {
    let mut validation: BlockValidation =
        serde_json::from_slice(&gunzip(data)?).map_err(|e| e.to_string())?;
    if validation.is_fork == is_fork {
        return Ok(None);
    }
    validation.is_fork = is_fork;
    let json = serde_json::to_vec(&validation).map_err(|e| e.to_string())?;
    Ok(Some(gzip(&json)))
}

pub fn gzip(data: &[u8]) -> Vec<u8> {
    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    encoder.write_all(data).expect("write to vec");
    encoder.finish().expect("write to vec")
}

fn gunzip(data: &[u8]) -> Result<Vec<u8>, String> {
    let mut out = vec![];
    GzDecoder::new(data)
        .read_to_end(&mut out)
        .map_err(|e| format!("gunzip: {}", e))?;
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn record(number: u64, id: u8, parent: u8, root: u8) -> SpoolRecord {
        SpoolRecord {
            hash: H256::repeat_byte(id),
            parent_hash: H256::repeat_byte(parent),
            number,
            timestamp: 1,
            state_root: H256::repeat_byte(root),
            parent_state_root: H256::zero(),
            header: vec![],
            block_file: vec![],
            validation: vec![],
            state_diff: vec![id],
        }
    }

    #[test]
    fn metrics_are_registered_before_they_are_enabled() {
        assert!(!metrics::is_enabled());
        let metrics = UploadMetrics::register(false);
        let mut chain = AnnouncedChain::new(0, 100);
        metrics.set_head(&chain);
        chain.track(&BlockContext {
            timestamp: 1_798_008_154,
            ..BlockContext::from(&record(1, 1, 0, 10))
        });
        metrics.set_head(&chain);
        metrics.s3_upload_retry.inc(2);
        metrics.block_push.update(5);

        let registry = DEFAULT_REGISTRY.read();
        let value = |name| registry.get_all()[name].get_value();
        assert_eq!(value("chain_head_block"), "1");
        assert_eq!(value("pipeline_block_time"), "1798008154");
        assert_eq!(value("pipeline_node_info"), "role=writer");
        assert!(value("pipeline_block_push").contains("p50: 5,"));
        assert_eq!(value("pipeline_s3_upload_retry"), "2");
    }

    #[test]
    fn last_block_with_a_state_root_writes_its_diff() {
        let mut unchanged = record(4, 5, 4, 7);
        unchanged.parent_state_root = unchanged.state_root;
        let records = [
            record(1, 1, 0, 10),
            record(2, 2, 1, 20),
            record(2, 3, 1, 20),
            record(3, 4, 3, 30),
            unchanged,
        ];
        assert_eq!(
            last_of_each_state_root(&records.iter().collect::<Vec<_>>()),
            [true, false, true, true, false]
        );
    }

    #[test]
    fn marks_the_final_branch() {
        let mut chain = AnnouncedChain::new(0, 100);
        let mut notifications = vec![];
        // block 2 is replaced by 3, which is replaced by 2 again
        for r in [
            record(1, 1, 0, 10),
            record(2, 2, 1, 20),
            record(2, 3, 1, 21),
            record(2, 2, 1, 20),
        ] {
            match chain.plan_unannounced(&BlockContext::from(&r)) {
                Plan::Announce(n) => {
                    chain.apply(&n);
                    merge(&mut notifications, n);
                }
                other => panic!("unexpected plan {:?}", other),
            }
        }
        let marks: Vec<_> = fork_marks(&notifications)
            .into_iter()
            .map(|((number, hash), fork)| (number, hash.0[0], fork))
            .collect();
        assert_eq!(marks, [(1, 1, false), (2, 2, false), (2, 3, true)]);
    }

    #[test]
    fn backup_uploads_validations_as_forks() {
        let json = br#"{"validation_hash":854763,"is_fork":false,"txs_count":1,"events_count":2,"traces_count":3,"error_events_count":4,"error_traces_count":5,"storage_contracts_count":6}"#;
        let marked = as_fork(&gzip(json));
        // the leader clears the mark when it announces the block
        assert_eq!(as_fork(&marked), marked);
        let cleared = with_fork_mark(&marked, false).unwrap().unwrap();
        assert_eq!(gunzip(&cleared).unwrap(), json);
    }

    #[test]
    fn fork_mark_keeps_the_other_fields() {
        let json = br#"{"validation_hash":854763,"is_fork":false,"txs_count":1,"events_count":2,"traces_count":3,"error_events_count":4,"error_traces_count":5,"storage_contracts_count":6}"#;
        let marked = with_fork_mark(&gzip(json), true).unwrap().unwrap();
        assert_eq!(
            String::from_utf8(gunzip(&marked).unwrap()).unwrap(),
            String::from_utf8_lossy(json).replace("false", "true")
        );
        assert_eq!(with_fork_mark(&marked, true).unwrap(), None);
    }
}
