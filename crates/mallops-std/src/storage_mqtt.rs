//! `std/storage.mqtt`: publishes a `dataset`, `features` or `metrics` artifact to an MQTT 5
//! broker (#36, ADR-0009 D2).
//!
//! Exactly one of the three optional input ports (`dataset`, `features`, `metrics`) must be wired.
//! For `dataset` and `features` (Parquet), each row is published as one JSON object message to the
//! expanded `topic` template (`{column}` placeholders). For `metrics` (`metrics.json`), one message
//! is published with the `metrics.json` content (placeholders are rejected).
//!
//! Publishing is an external side effect: `cache_policy` is [`CachePolicy::Uncacheable`] so a
//! cache hit never skips publishing. The output is a `metrics` artifact (`metrics.json`) with
//! `{"published": n, "failed": n}`; the block returns `Ok` only when `failed == 0`.

use std::collections::HashMap;
use std::pin::pin;
use std::task::Poll;
use std::time::Duration;

use arrow_array::temporal_conversions::{as_date, as_datetime};
use arrow_array::types::{Date32Type, TimestampMillisecondType};
use arrow_array::{
    Array, BooleanArray, Date32Array, Float32Array, Float64Array, Int8Array, Int16Array,
    Int32Array, Int64Array, LargeStringArray, RecordBatch, StringArray, TimestampMillisecondArray,
    UInt8Array, UInt16Array, UInt32Array, UInt64Array,
};
use mallops_core::{
    Artifact, ArtifactKind, Block, BlockOutcome, BlockSpec, BoxFuture, CachePolicy, CancelToken,
    Context, DraftPayload, Error, Inputs, Manifest, OutputDraft, OutputDrafts, Port, Stage,
};
use rumqttc::mqttbytes::QoS;
use rumqttc::mqttbytes::v5::{ConnectReturnCode, Packet, PubAckReason};
use rumqttc::{AsyncClient, Event, MqttOptions, Outgoing, PublishOptions};
use serde::Deserialize;
use serde_json::{Map, Value, json};
use tokio::time::Instant;

use crate::ingest::{DATA_FILE, blocking, parse_config, read_parquet_batch};
use crate::mqtt::Connection;

const DATASET: &str = "dataset";
const FEATURES: &str = "features";
const METRICS: &str = "metrics";
const METRICS_FILE: &str = "metrics.json";

const DEFAULT_QOS: u8 = 1;
const DEFAULT_ACK_TIMEOUT: Duration = Duration::from_secs(10);
const DISCONNECT_TIMEOUT: Duration = Duration::from_millis(500);
const MAX_INFLIGHT: usize = 32;
const CLIENT_CAPACITY: usize = 64;

const fn default_qos() -> u8 {
    DEFAULT_QOS
}

/// Validated `with:` configuration of `std/storage.mqtt`.
#[derive(Debug, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
struct Config {
    /// MQTT 5 broker connection settings.
    connection: Connection,
    /// MQTT publish topic or `{column}` template (placeholders are expanded per row for
    /// `dataset` / `features` and forbidden for `metrics`).
    #[cfg_attr(feature = "schema", schemars(length(min = 1)))]
    topic: String,
    /// MQTT QoS level: `0` (at-most-once) or `1` (at-least-once, default `1`).
    #[serde(default = "default_qos")]
    #[cfg_attr(feature = "schema", schemars(range(min = 0, max = 1)))]
    qos: u8,
    /// Whether the broker retains published messages (default `false`).
    #[serde(default)]
    retain: bool,
}

impl Config {
    fn parse(raw: &Value) -> Result<(Self, TopicTemplate), Error> {
        let cfg: Self = parse_config(raw)?;
        cfg.connection.validate()?;
        let template = TopicTemplate::parse(&cfg.topic)?;
        if cfg.qos > 1 {
            return Err(Error::Config(format!(
                "`qos` must be 0 or 1, got {}",
                cfg.qos
            )));
        }
        Ok((cfg, template))
    }

    fn mqtt_qos(&self) -> QoS {
        if self.qos == 0 {
            QoS::AtMostOnce
        } else {
            QoS::AtLeastOnce
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum TopicSegment {
    Literal(String),
    Column(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct TopicTemplate {
    segments: Vec<TopicSegment>,
}

impl TopicTemplate {
    fn parse(raw: &str) -> Result<Self, Error> {
        if raw.is_empty() {
            return Err(Error::Config("`topic` must not be empty".into()));
        }
        let mut segments = Vec::new();
        let mut buf = String::new();
        let mut in_placeholder = false;

        for ch in raw.chars() {
            if in_placeholder {
                match ch {
                    '}' => {
                        if buf.trim().is_empty() {
                            return Err(Error::Config(
                                "invalid `topic` template: empty `{}` placeholder".into(),
                            ));
                        }
                        if buf != buf.trim() {
                            return Err(Error::Config(
                                "invalid `topic` template: placeholder name must not have leading or trailing whitespace"
                                    .into(),
                            ));
                        }
                        segments.push(TopicSegment::Column(std::mem::take(&mut buf)));
                        in_placeholder = false;
                    }
                    '{' => {
                        return Err(Error::Config(
                            "invalid `topic` template: nested `{` inside placeholder".into(),
                        ));
                    }
                    '\0' => {
                        return Err(Error::Config(
                            "invalid `topic` template: NUL character is not allowed".into(),
                        ));
                    }
                    _ => buf.push(ch),
                }
            } else {
                match ch {
                    '{' => {
                        if !buf.is_empty() {
                            segments.push(TopicSegment::Literal(std::mem::take(&mut buf)));
                        }
                        in_placeholder = true;
                    }
                    '}' => {
                        return Err(Error::Config(
                            "invalid `topic` template: unmatched `}`".into(),
                        ));
                    }
                    '+' | '#' | '\0' => {
                        return Err(Error::Config(
                            "invalid `topic`: MQTT publish topics must not contain `+`, `#`, or NUL"
                                .into(),
                        ));
                    }
                    _ => buf.push(ch),
                }
            }
        }

        if in_placeholder {
            return Err(Error::Config(
                "invalid `topic` template: unclosed `{`".into(),
            ));
        }
        if !buf.is_empty() {
            segments.push(TopicSegment::Literal(buf));
        }
        if !segments
            .iter()
            .any(|s| matches!(s, TopicSegment::Column(_)))
        {
            let literal: String = segments
                .iter()
                .filter_map(|s| match s {
                    TopicSegment::Literal(l) => Some(l.as_str()),
                    TopicSegment::Column(_) => None,
                })
                .collect();
            validate_rendered_topic(&literal, None)?;
        }
        Ok(Self { segments })
    }

    fn has_placeholders(&self) -> bool {
        self.segments
            .iter()
            .any(|s| matches!(s, TopicSegment::Column(_)))
    }

    fn placeholder_columns(&self) -> impl Iterator<Item = &str> {
        self.segments.iter().filter_map(|s| match s {
            TopicSegment::Column(name) => Some(name.as_str()),
            TopicSegment::Literal(_) => None,
        })
    }

    fn static_topic(&self) -> Result<String, Error> {
        if self.has_placeholders() {
            return Err(Error::Config(
                "`topic` template placeholders are not supported for `metrics` input".into(),
            ));
        }
        let mut out = String::new();
        for seg in &self.segments {
            if let TopicSegment::Literal(lit) = seg {
                out.push_str(lit);
            }
        }
        validate_rendered_topic(&out, None)?;
        Ok(out)
    }

    fn render(&self, row: &Map<String, Value>, row_idx: usize) -> Result<String, Error> {
        let mut out = String::new();
        for seg in &self.segments {
            match seg {
                TopicSegment::Literal(lit) => out.push_str(lit),
                TopicSegment::Column(col) => {
                    let val = row.get(col).ok_or_else(|| {
                        Error::Config(format!(
                            "topic placeholder `{{{col}}}` references unknown column `{col}`"
                        ))
                    })?;
                    match val {
                        Value::Null => {
                            return Err(Error::Runtime(format!(
                                "topic placeholder `{{{col}}}` has a null value at row {row_idx}"
                            )));
                        }
                        Value::String(s) => out.push_str(s),
                        Value::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
                        Value::Number(n) => out.push_str(&n.to_string()),
                        other => {
                            return Err(Error::Runtime(format!(
                                "topic placeholder `{{{col}}}` has unsupported value `{other}` at row {row_idx}"
                            )));
                        }
                    }
                }
            }
        }
        validate_rendered_topic(&out, Some(row_idx))?;
        Ok(out)
    }
}

fn validate_rendered_topic(topic: &str, row_idx: Option<usize>) -> Result<(), Error> {
    let at = |msg: &str| match row_idx {
        Some(i) => Error::Runtime(format!("invalid MQTT topic at row {i}: {msg}")),
        None => Error::Config(format!("invalid `topic`: {msg}")),
    };
    if topic.is_empty() {
        return Err(at("rendered topic must not be empty"));
    }
    if topic.len() > usize::from(u16::MAX) {
        return Err(at("topic exceeds maximum MQTT length (65535 bytes)"));
    }
    if topic.chars().any(|c| matches!(c, '+' | '#' | '\0')) {
        return Err(at("MQTT publish topics must not contain `+`, `#`, or NUL"));
    }
    Ok(())
}

/// Typed view over one Arrow column for JSON row serialization.
enum ColumnView<'a> {
    Bool(&'a BooleanArray),
    I8(&'a Int8Array),
    I16(&'a Int16Array),
    I32(&'a Int32Array),
    I64(&'a Int64Array),
    U8(&'a UInt8Array),
    U16(&'a UInt16Array),
    U32(&'a UInt32Array),
    U64(&'a UInt64Array),
    F32(&'a Float32Array),
    F64(&'a Float64Array),
    Utf8(&'a StringArray),
    LargeUtf8(&'a LargeStringArray),
    Date32(&'a Date32Array),
    TimestampMs(&'a TimestampMillisecondArray),
}

impl<'a> ColumnView<'a> {
    fn new(batch: &'a RecordBatch, idx: usize, name: &str) -> Result<Self, Error> {
        let array = batch.column(idx);
        let any = array.as_any();
        any.downcast_ref::<BooleanArray>()
            .map(Self::Bool)
            .or_else(|| any.downcast_ref::<Int8Array>().map(Self::I8))
            .or_else(|| any.downcast_ref::<Int16Array>().map(Self::I16))
            .or_else(|| any.downcast_ref::<Int32Array>().map(Self::I32))
            .or_else(|| any.downcast_ref::<Int64Array>().map(Self::I64))
            .or_else(|| any.downcast_ref::<UInt8Array>().map(Self::U8))
            .or_else(|| any.downcast_ref::<UInt16Array>().map(Self::U16))
            .or_else(|| any.downcast_ref::<UInt32Array>().map(Self::U32))
            .or_else(|| any.downcast_ref::<UInt64Array>().map(Self::U64))
            .or_else(|| any.downcast_ref::<Float32Array>().map(Self::F32))
            .or_else(|| any.downcast_ref::<Float64Array>().map(Self::F64))
            .or_else(|| any.downcast_ref::<StringArray>().map(Self::Utf8))
            .or_else(|| any.downcast_ref::<LargeStringArray>().map(Self::LargeUtf8))
            .or_else(|| any.downcast_ref::<Date32Array>().map(Self::Date32))
            .or_else(|| {
                any.downcast_ref::<TimestampMillisecondArray>()
                    .map(Self::TimestampMs)
            })
            .ok_or_else(|| {
                Error::Runtime(format!(
                    "column `{name}` has unsupported type {}",
                    array.data_type()
                ))
            })
    }

    fn json(&self, row: usize) -> Value {
        match self {
            Self::Bool(a) if a.is_valid(row) => a.value(row).into(),
            Self::I8(a) if a.is_valid(row) => a.value(row).into(),
            Self::I16(a) if a.is_valid(row) => a.value(row).into(),
            Self::I32(a) if a.is_valid(row) => a.value(row).into(),
            Self::I64(a) if a.is_valid(row) => a.value(row).into(),
            Self::U8(a) if a.is_valid(row) => a.value(row).into(),
            Self::U16(a) if a.is_valid(row) => a.value(row).into(),
            Self::U32(a) if a.is_valid(row) => a.value(row).into(),
            Self::U64(a) if a.is_valid(row) => a.value(row).into(),
            Self::F32(a) if a.is_valid(row) => {
                serde_json::Number::from_f64(f64::from(a.value(row)))
                    .map_or(Value::Null, Value::Number)
            }
            Self::F64(a) if a.is_valid(row) => {
                serde_json::Number::from_f64(a.value(row)).map_or(Value::Null, Value::Number)
            }
            Self::Utf8(a) if a.is_valid(row) => a.value(row).into(),
            Self::LargeUtf8(a) if a.is_valid(row) => a.value(row).into(),
            Self::Date32(a) if a.is_valid(row) => as_date::<Date32Type>(i64::from(a.value(row)))
                .map_or(Value::Null, |d| {
                    Value::String(d.format("%Y-%m-%d").to_string())
                }),
            Self::TimestampMs(a) if a.is_valid(row) => {
                as_datetime::<TimestampMillisecondType>(a.value(row)).map_or(Value::Null, |dt| {
                    Value::String(dt.format("%Y-%m-%dT%H:%M:%S%.3fZ").to_string())
                })
            }
            _ => Value::Null,
        }
    }
}

struct Message {
    topic: String,
    payload: Vec<u8>,
}

fn batch_to_messages(
    batch: &RecordBatch,
    template: &TopicTemplate,
    cancel: &CancelToken,
) -> Result<Vec<Message>, Error> {
    let schema = batch.schema();
    for col in template.placeholder_columns() {
        if schema.index_of(col).is_err() {
            return Err(Error::Config(format!(
                "topic placeholder `{{{col}}}` references unknown column `{col}`"
            )));
        }
    }
    let cols: Vec<(String, ColumnView<'_>)> = schema
        .fields()
        .iter()
        .enumerate()
        .map(|(i, f)| ColumnView::new(batch, i, f.name()).map(|v| (f.name().clone(), v)))
        .collect::<Result<_, _>>()?;

    let mut messages = Vec::with_capacity(batch.num_rows());
    for row_idx in 0..batch.num_rows() {
        if cancel.is_cancelled() {
            return Err(Error::Cancelled);
        }
        let mut obj = Map::with_capacity(cols.len());
        for (name, view) in &cols {
            obj.insert(name.clone(), view.json(row_idx));
        }
        let topic = template.render(&obj, row_idx)?;
        let payload = serde_json::to_vec(&Value::Object(obj))
            .map_err(|e| Error::Runtime(format!("failed to serialize row {row_idx}: {e}")))?;
        messages.push(Message { topic, payload });
    }
    Ok(messages)
}

enum SelectedInput<'a> {
    Tabular(&'a Artifact),
    Metrics(&'a Artifact),
}

fn select_input(inputs: &Inputs) -> Result<SelectedInput<'_>, Error> {
    match (
        inputs.try_get(DATASET),
        inputs.try_get(FEATURES),
        inputs.try_get(METRICS),
    ) {
        (Some(a), None, None) | (None, Some(a), None) => Ok(SelectedInput::Tabular(a)),
        (None, None, Some(a)) => Ok(SelectedInput::Metrics(a)),
        (None, None, None) => Err(Error::Config(
            "exactly one input port (`dataset`, `features`, or `metrics`) must be wired; none provided"
                .into(),
        )),
        _ => Err(Error::Config(
            "exactly one input port (`dataset`, `features`, or `metrics`) must be wired; multiple provided"
                .into(),
        )),
    }
}

enum PollOutcome<T> {
    Ready(T),
    TimedOut,
    Cancelled,
}

async fn poll_with_deadline<F, T>(fut: F, deadline: Instant, cancel: &CancelToken) -> PollOutcome<T>
where
    F: std::future::Future<Output = T>,
{
    let mut fut = pin!(fut);
    let mut sleep = pin!(tokio::time::sleep_until(deadline));
    let mut cancelled = pin!(cancel.cancelled());
    std::future::poll_fn(|cx| {
        if cancelled.as_mut().poll(cx).is_ready() {
            return Poll::Ready(PollOutcome::Cancelled);
        }
        if let Poll::Ready(val) = fut.as_mut().poll(cx) {
            return Poll::Ready(PollOutcome::Ready(val));
        }
        if sleep.as_mut().poll(cx).is_ready() {
            return Poll::Ready(PollOutcome::TimedOut);
        }
        Poll::Pending
    })
    .await
}

struct PublishCounts {
    published: u64,
    failed: u64,
    last_error: Option<String>,
}

fn is_puback_success(reason: PubAckReason) -> bool {
    matches!(
        reason,
        PubAckReason::Success | PubAckReason::NoMatchingSubscribers
    )
}

async fn publish_messages(
    opts: MqttOptions,
    messages: Vec<Message>,
    qos: QoS,
    retain: bool,
    ack_timeout: Duration,
    cancel: &CancelToken,
) -> Result<PublishCounts, Error> {
    let total = messages.len() as u64;
    if total == 0 {
        return Ok(PublishCounts {
            published: 0,
            failed: 0,
            last_error: None,
        });
    }

    let (client, mut eventloop) = AsyncClient::builder(opts).capacity(CLIENT_CAPACITY).build();

    // Wait for CONNACK before publishing.
    let connect_deadline = Instant::now() + ack_timeout;
    let max_inflight = loop {
        match poll_with_deadline(eventloop.poll(), connect_deadline, cancel).await {
            PollOutcome::Cancelled => return Err(Error::Cancelled),
            PollOutcome::TimedOut => {
                return Ok(PublishCounts {
                    published: 0,
                    failed: total,
                    last_error: Some("timed out waiting for MQTT CONNACK".into()),
                });
            }
            PollOutcome::Ready(Ok(Event::Incoming(Packet::ConnAck(ack)))) => {
                if ack.code != ConnectReturnCode::Success {
                    return Ok(PublishCounts {
                        published: 0,
                        failed: total,
                        last_error: Some(format!(
                            "MQTT broker rejected connection: {:?}",
                            ack.code
                        )),
                    });
                }
                let broker_max = ack
                    .properties
                    .and_then(|p| p.receive_max)
                    .map_or(MAX_INFLIGHT, usize::from);
                break broker_max.clamp(1, MAX_INFLIGHT);
            }
            PollOutcome::Ready(Ok(_)) => {}
            PollOutcome::Ready(Err(e)) => {
                return Ok(PublishCounts {
                    published: 0,
                    failed: total,
                    last_error: Some(format!("MQTT connection error: {e}")),
                });
            }
        }
    };

    let pub_opts = PublishOptions::new(qos).retain(retain);

    let counts = match qos {
        QoS::AtMostOnce => {
            publish_qos0(
                &client,
                &mut eventloop,
                messages,
                pub_opts,
                ack_timeout,
                cancel,
            )
            .await?
        }
        QoS::AtLeastOnce => {
            publish_qos1(
                &client,
                &mut eventloop,
                messages,
                pub_opts,
                max_inflight,
                ack_timeout,
                cancel,
            )
            .await?
        }
        QoS::ExactlyOnce => unreachable!("QoS 2 is rejected during config validation"),
    };

    // Best-effort clean disconnect so all buffered packets (especially QoS 0) flush to the wire.
    if counts.failed == 0 && client.disconnect().await.is_ok() {
        let disconnect_deadline = Instant::now() + DISCONNECT_TIMEOUT;
        while let PollOutcome::Ready(Ok(ev)) =
            poll_with_deadline(eventloop.poll(), disconnect_deadline, cancel).await
        {
            if matches!(ev, Event::Outgoing(Outgoing::Disconnect)) {
                break;
            }
        }
    }

    Ok(counts)
}

async fn publish_qos0(
    client: &AsyncClient,
    eventloop: &mut rumqttc::EventLoop,
    messages: Vec<Message>,
    pub_opts: PublishOptions,
    send_timeout: Duration,
    cancel: &CancelToken,
) -> Result<PublishCounts, Error> {
    let mut published: u64 = 0;
    let mut iter = messages.into_iter();
    while let Some(msg) = iter.next() {
        if cancel.is_cancelled() {
            return Err(Error::Cancelled);
        }
        if let Err(e) = client
            .publish(msg.topic, msg.payload, pub_opts.clone())
            .await
        {
            let failed = 1 + iter.len() as u64;
            return Ok(PublishCounts {
                published,
                failed,
                last_error: Some(format!("MQTT publish enqueue error: {e}")),
            });
        }
        let deadline = Instant::now() + send_timeout;
        loop {
            match poll_with_deadline(eventloop.poll(), deadline, cancel).await {
                PollOutcome::Cancelled => return Err(Error::Cancelled),
                PollOutcome::TimedOut => {
                    let failed = 1 + iter.len() as u64;
                    return Ok(PublishCounts {
                        published,
                        failed,
                        last_error: Some("timed out sending QoS 0 MQTT publish".into()),
                    });
                }
                PollOutcome::Ready(Ok(Event::Outgoing(Outgoing::Publish(_)))) => {
                    published += 1;
                    break;
                }
                PollOutcome::Ready(Ok(_)) => {}
                PollOutcome::Ready(Err(e)) => {
                    let failed = 1 + iter.len() as u64;
                    return Ok(PublishCounts {
                        published,
                        failed,
                        last_error: Some(format!("MQTT connection error: {e}")),
                    });
                }
            }
        }
    }
    Ok(PublishCounts {
        published,
        failed: 0,
        last_error: None,
    })
}

async fn publish_qos1(
    client: &AsyncClient,
    eventloop: &mut rumqttc::EventLoop,
    messages: Vec<Message>,
    pub_opts: PublishOptions,
    max_inflight: usize,
    ack_timeout: Duration,
    cancel: &CancelToken,
) -> Result<PublishCounts, Error> {
    let mut iter = messages.into_iter();
    let mut queued: usize = 0;
    let mut queued_deadline: Option<Instant> = None;
    let mut inflight: HashMap<u16, Instant> = HashMap::new();
    let mut published: u64 = 0;
    let mut failed: u64 = 0;
    let mut last_error: Option<String> = None;

    while iter.len() > 0 || queued > 0 || !inflight.is_empty() {
        if cancel.is_cancelled() {
            return Err(Error::Cancelled);
        }
        while queued + inflight.len() < max_inflight {
            let Some(msg) = iter.next() else {
                break;
            };
            if let Err(e) = client
                .publish(msg.topic, msg.payload, pub_opts.clone())
                .await
            {
                failed += 1 + (iter.len() + queued + inflight.len()) as u64;
                last_error = Some(format!("MQTT publish enqueue error: {e}"));
                return Ok(PublishCounts {
                    published,
                    failed,
                    last_error,
                });
            }
            queued += 1;
            queued_deadline.get_or_insert_with(|| Instant::now() + ack_timeout);
        }

        let deadline = inflight
            .values()
            .copied()
            .min()
            .or(queued_deadline)
            .unwrap_or_else(|| Instant::now() + ack_timeout);

        match poll_with_deadline(eventloop.poll(), deadline, cancel).await {
            PollOutcome::Cancelled => return Err(Error::Cancelled),
            PollOutcome::TimedOut => {
                let now = Instant::now();
                let before = inflight.len();
                inflight.retain(|_, exp| *exp > now);
                let expired = before - inflight.len();
                if expired > 0 {
                    failed += expired as u64;
                    last_error.get_or_insert_with(|| "timed out waiting for MQTT PUBACK".into());
                } else if queued > 0 {
                    failed += (queued + iter.len()) as u64;
                    last_error = Some("timed out sending MQTT publish".into());
                    break;
                }
            }
            PollOutcome::Ready(Ok(Event::Outgoing(Outgoing::Publish(pkid)))) => {
                queued = queued.saturating_sub(1);
                queued_deadline = (queued > 0).then(|| Instant::now() + ack_timeout);
                inflight.insert(pkid, Instant::now() + ack_timeout);
            }
            PollOutcome::Ready(Ok(Event::Incoming(Packet::PubAck(ack)))) => {
                if inflight.remove(&ack.pkid).is_some() {
                    if is_puback_success(ack.reason) {
                        published += 1;
                    } else {
                        failed += 1;
                        last_error.get_or_insert_with(|| {
                            format!("MQTT broker rejected publish: {:?}", ack.reason)
                        });
                    }
                }
            }
            PollOutcome::Ready(Ok(_)) => {}
            PollOutcome::Ready(Err(e)) => {
                failed += (inflight.len() + queued + iter.len()) as u64;
                last_error = Some(format!("MQTT connection error: {e}"));
                break;
            }
        }
    }

    Ok(PublishCounts {
        published,
        failed,
        last_error,
    })
}

/// The `std/storage.mqtt` block.
pub(crate) struct StorageMqtt {
    spec: BlockSpec,
    ack_timeout: Duration,
}

impl StorageMqtt {
    /// Creates `std/storage.mqtt`.
    pub(crate) fn new() -> Self {
        Self::with_ack_timeout(DEFAULT_ACK_TIMEOUT)
    }

    fn with_ack_timeout(ack_timeout: Duration) -> Self {
        let spec = BlockSpec::new("std/storage.mqtt", "0.1.0", Stage::DataStorage)
            .with_input(
                Port::new(DATASET, ArtifactKind::Dataset)
                    .with_format("parquet")
                    .optional(),
            )
            .with_input(
                Port::new(FEATURES, ArtifactKind::Features)
                    .with_format("parquet")
                    .optional(),
            )
            .with_input(
                Port::new(METRICS, ArtifactKind::Metrics)
                    .with_format("json")
                    .optional(),
            )
            .with_output(Port::new(METRICS, ArtifactKind::Metrics).with_format("json"));
        #[cfg(feature = "schema")]
        let spec = spec.with_config_schema(crate::schema_of::<Config>());
        Self { spec, ack_timeout }
    }
}

impl Block for StorageMqtt {
    fn spec(&self) -> &BlockSpec {
        &self.spec
    }

    fn validate_config(&self, config: &Value) -> Result<(), Error> {
        Config::parse(config).map(|_| ())
    }

    fn cache_policy<'a>(&'a self, _ctx: &'a Context) -> BoxFuture<'a, Result<CachePolicy, Error>> {
        Box::pin(async { Ok(CachePolicy::Uncacheable) })
    }

    fn run<'a>(
        &'a self,
        ctx: &'a Context,
        inputs: Inputs,
    ) -> BoxFuture<'a, Result<BlockOutcome, Error>> {
        Box::pin(async move {
            if ctx.cancel().is_cancelled() {
                return Err(Error::Cancelled);
            }
            let (cfg, template) = Config::parse(ctx.config())?;
            let selected = select_input(&inputs)?;
            let mqtt_opts = cfg.connection.options(ctx, false)?;

            let messages = match selected {
                SelectedInput::Tabular(artifact) => {
                    let dir = ctx
                        .store()
                        .fetch(&artifact.id(), &ctx.workdir().join("input"))
                        .await?;
                    if ctx.cancel().is_cancelled() {
                        return Err(Error::Cancelled);
                    }
                    let path = dir.join(DATA_FILE);
                    let cancel = ctx.cancel().clone();
                    blocking(move || {
                        let batch = read_parquet_batch(&path, &cancel)?;
                        batch_to_messages(&batch, &template, &cancel)
                    })
                    .await?
                }
                SelectedInput::Metrics(artifact) => {
                    let topic = template.static_topic()?;
                    let dir = ctx
                        .store()
                        .fetch(&artifact.id(), &ctx.workdir().join("input"))
                        .await?;
                    if ctx.cancel().is_cancelled() {
                        return Err(Error::Cancelled);
                    }
                    let file = dir.join(METRICS_FILE);
                    let bytes = std::fs::read(&file)
                        .map_err(|e| Error::Runtime(format!("{}: {e}", file.display())))?;
                    serde_json::from_slice::<Value>(&bytes).map_err(|e| {
                        Error::Runtime(format!("invalid JSON in {}: {e}", file.display()))
                    })?;
                    vec![Message {
                        topic,
                        payload: bytes,
                    }]
                }
            };

            let counts = publish_messages(
                mqtt_opts,
                messages,
                cfg.mqtt_qos(),
                cfg.retain,
                self.ack_timeout,
                ctx.cancel(),
            )
            .await?;

            if counts.failed > 0 {
                let detail = counts
                    .last_error
                    .as_deref()
                    .map_or(String::new(), |e| format!(": {e}"));
                return Err(Error::Runtime(format!(
                    "MQTT publish incomplete (published: {}, failed: {}){detail}",
                    counts.published, counts.failed
                )));
            }

            let metrics_path = ctx.workdir().join(METRICS_FILE);
            let payload = serde_json::to_vec(&json!({
                "published": counts.published,
                "failed": counts.failed,
            }))
            .map_err(|e| Error::Runtime(format!("failed to serialize metrics: {e}")))?;
            std::fs::write(&metrics_path, payload)
                .map_err(|e| Error::Runtime(format!("{}: {e}", metrics_path.display())))?;

            let manifest = Manifest::new(ArtifactKind::Metrics, "json");
            let drafts = OutputDrafts::new().with(
                METRICS,
                OutputDraft::new(manifest, DraftPayload::File(metrics_path)),
            );
            Ok(BlockOutcome::Produced(drafts))
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use arrow_array::{
        ArrayRef, BooleanArray, Date32Array, Float64Array, Int64Array, RecordBatch,
        RecordBatchIterator, StringArray, TimestampMillisecondArray,
    };
    use mallops_core::{
        Artifact, ArtifactKind, ArtifactStore, Block, BlockOutcome, CachePolicy, CancelSource,
        Context, DraftPayload, Error, Inputs, Manifest, MemorySecretProvider, MemoryStore,
        PayloadSource, RunId,
    };
    use rumqttc::mqttbytes::QoS;
    use rumqttc::mqttbytes::v5::Packet;
    use rumqttc::{AsyncClient, Event};
    use serde_json::{Value, json};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use super::*;
    use crate::ingest::write_parquet;
    use crate::mqtt::test_broker;

    fn test_ctx(
        store: Arc<MemoryStore>,
        config: Value,
    ) -> (Context, CancelSource, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let cancel = CancelSource::new();
        let ctx = Context::new(
            RunId::new(),
            dir.path().to_path_buf(),
            store,
            config,
            cancel.token(),
            Arc::new(MemorySecretProvider::default()),
        );
        (ctx, cancel, dir)
    }

    async fn put_parquet(store: &MemoryStore, kind: ArtifactKind, batch: &RecordBatch) -> Artifact {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join(DATA_FILE);
        let cancel = CancelSource::new().token();
        write_parquet(
            RecordBatchIterator::new([Ok(batch.clone())], batch.schema()),
            &file,
            &file,
            &cancel,
        )
        .unwrap();
        let manifest = Manifest::new(kind, "parquet");
        let id = store
            .put(manifest.clone(), PayloadSource::File(&file))
            .await
            .unwrap();
        Artifact::new(id, manifest)
    }

    async fn put_metrics(store: &MemoryStore, doc: &Value) -> Artifact {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join(METRICS_FILE);
        std::fs::write(&file, serde_json::to_vec(doc).unwrap()).unwrap();
        let manifest = Manifest::new(ArtifactKind::Metrics, "json");
        let id = store
            .put(manifest.clone(), PayloadSource::File(&file))
            .await
            .unwrap();
        Artifact::new(id, manifest)
    }

    fn read_output_metrics(outcome: BlockOutcome) -> Value {
        let BlockOutcome::Produced(drafts) = outcome else {
            panic!("expected Produced outcome");
        };
        let draft = drafts.get(METRICS).expect("metrics output");
        assert_eq!(draft.manifest.kind, ArtifactKind::Metrics);
        assert_eq!(draft.manifest.format, "json");
        let DraftPayload::File(path) = &draft.payload else {
            panic!("expected DraftPayload::File");
        };
        serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap()
    }

    struct Received {
        topic: String,
        payload: Vec<u8>,
        retain: bool,
        qos: QoS,
    }

    /// Starts a subscriber on `filter` and waits until SUBACK before returning a receiver task.
    async fn start_subscriber(
        port: u16,
        client_id: &str,
        filter: &str,
        qos: QoS,
        expected: usize,
    ) -> tokio::task::JoinHandle<Vec<Received>> {
        let conn: Connection = serde_json::from_value(json!({
            "url": format!("mqtt://127.0.0.1:{port}"),
            "client_id": client_id,
        }))
        .unwrap();
        let (ctx, _c, _d) = test_ctx(Arc::new(MemoryStore::new()), json!({}));
        let opts = conn.options(&ctx, false).unwrap();
        let (client, mut el) = AsyncClient::builder(opts).capacity(64).build();
        client.subscribe(filter, qos).await.unwrap();

        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let ev = tokio::time::timeout_at(deadline, el.poll())
                .await
                .expect("suback timeout")
                .expect("subscriber poll error");
            if matches!(ev, Event::Incoming(Packet::SubAck(_))) {
                break;
            }
        }

        tokio::spawn(async move {
            let mut got = Vec::with_capacity(expected);
            let deadline = Instant::now() + Duration::from_secs(5);
            while got.len() < expected {
                let ev = tokio::time::timeout_at(deadline, el.poll())
                    .await
                    .expect("receive timeout")
                    .expect("subscriber poll error");
                if let Event::Incoming(Packet::Publish(p)) = ev {
                    got.push(Received {
                        topic: String::from_utf8(p.topic.to_vec()).unwrap(),
                        payload: p.payload.to_vec(),
                        retain: p.retain,
                        qos: p.qos,
                    });
                }
            }
            let _ = client.disconnect().await;
            got
        })
    }

    fn sample_dataset() -> RecordBatch {
        RecordBatch::try_from_iter([
            (
                "device_id",
                Arc::new(StringArray::from(vec!["dev-1", "dev-2", "dev-1"])) as ArrayRef,
            ),
            ("seq", Arc::new(Int64Array::from(vec![10, 20, 30])) as _),
            (
                "score",
                Arc::new(Float64Array::from(vec![Some(0.9), None, Some(0.25)])) as _,
            ),
            (
                "ok",
                Arc::new(BooleanArray::from(vec![true, false, true])) as _,
            ),
        ])
        .unwrap()
    }

    #[tokio::test]
    async fn storage_mqtt_publishes_dataset_rows_with_topic_template_and_reports_counts() {
        let port = test_broker::start();
        let sub = start_subscriber(port, "sub-ds", "devices/+/pred", QoS::AtLeastOnce, 3).await;

        let store = Arc::new(MemoryStore::new());
        let artifact = put_parquet(&store, ArtifactKind::Dataset, &sample_dataset()).await;

        let config = json!({
            "connection": { "url": format!("mqtt://127.0.0.1:{port}"), "client_id": "pub-ds" },
            "topic": "devices/{device_id}/pred",
        });
        let (ctx, _c, _d) = test_ctx(store, config);
        let outcome = StorageMqtt::new()
            .run(&ctx, Inputs::new().with(DATASET, artifact))
            .await
            .unwrap();

        let metrics = read_output_metrics(outcome);
        assert_eq!(metrics, json!({ "published": 3, "failed": 0 }));

        let received = sub.await.unwrap();
        assert_eq!(received.len(), 3);
        let topics: Vec<&str> = received.iter().map(|m| m.topic.as_str()).collect();
        assert_eq!(
            topics,
            vec![
                "devices/dev-1/pred",
                "devices/dev-2/pred",
                "devices/dev-1/pred"
            ]
        );
        let payloads: Vec<Value> = received
            .iter()
            .map(|m| serde_json::from_slice(&m.payload).unwrap())
            .collect();
        assert_eq!(
            payloads,
            vec![
                json!({ "device_id": "dev-1", "seq": 10, "score": 0.9, "ok": true }),
                json!({ "device_id": "dev-2", "seq": 20, "score": null, "ok": false }),
                json!({ "device_id": "dev-1", "seq": 30, "score": 0.25, "ok": true }),
            ]
        );
        assert!(
            received
                .iter()
                .all(|m| !m.retain && m.qos == QoS::AtLeastOnce)
        );
    }

    #[tokio::test]
    async fn storage_mqtt_publishes_features_with_temporal_columns() {
        let port = test_broker::start();
        let sub = start_subscriber(port, "sub-feat", "feat/#", QoS::AtLeastOnce, 1).await;

        let batch = RecordBatch::try_from_iter([
            ("id", Arc::new(Int64Array::from(vec![7])) as ArrayRef),
            ("day", Arc::new(Date32Array::from(vec![19_723])) as _), // 2024-01-01
            (
                "ts",
                Arc::new(
                    TimestampMillisecondArray::from(vec![1_704_067_200_123]).with_timezone("UTC"),
                ) as _,
            ),
        ])
        .unwrap();

        let store = Arc::new(MemoryStore::new());
        let artifact = put_parquet(&store, ArtifactKind::Features, &batch).await;
        let config = json!({
            "connection": { "url": format!("mqtt://127.0.0.1:{port}"), "client_id": "pub-feat" },
            "topic": "feat/{id}/{day}",
        });
        let (ctx, _c, _d) = test_ctx(store, config);
        let outcome = StorageMqtt::new()
            .run(&ctx, Inputs::new().with(FEATURES, artifact))
            .await
            .unwrap();
        assert_eq!(
            read_output_metrics(outcome),
            json!({ "published": 1, "failed": 0 })
        );

        let received = sub.await.unwrap();
        assert_eq!(received[0].topic, "feat/7/2024-01-01");
        let payload: Value = serde_json::from_slice(&received[0].payload).unwrap();
        assert_eq!(
            payload,
            json!({ "id": 7, "day": "2024-01-01", "ts": "2024-01-01T00:00:00.123Z" })
        );
    }

    #[tokio::test]
    async fn storage_mqtt_publishes_metrics_artifact_as_single_message() {
        let port = test_broker::start();
        let sub = start_subscriber(port, "sub-metrics", "eval/metrics", QoS::AtLeastOnce, 1).await;

        let store = Arc::new(MemoryStore::new());
        let doc = json!({ "accuracy": 0.95, "f1": 0.92 });
        let artifact = put_metrics(&store, &doc).await;

        let config = json!({
            "connection": { "url": format!("mqtt://127.0.0.1:{port}"), "client_id": "pub-metrics" },
            "topic": "eval/metrics",
        });
        let (ctx, _c, _d) = test_ctx(store, config);
        let outcome = StorageMqtt::new()
            .run(&ctx, Inputs::new().with(METRICS, artifact))
            .await
            .unwrap();
        assert_eq!(
            read_output_metrics(outcome),
            json!({ "published": 1, "failed": 0 })
        );

        let received = sub.await.unwrap();
        assert_eq!(received.len(), 1);
        assert_eq!(received[0].topic, "eval/metrics");
        let got: Value = serde_json::from_slice(&received[0].payload).unwrap();
        assert_eq!(got, doc);
    }

    #[tokio::test]
    async fn storage_mqtt_supports_qos0_and_retain() {
        let port = test_broker::start();
        let store = Arc::new(MemoryStore::new());
        let doc = json!({ "rmse": 0.12 });
        let artifact = put_metrics(&store, &doc).await;

        // Publish BEFORE subscribing so delivery proves `retain: true` worked at the broker.
        let config = json!({
            "connection": { "url": format!("mqtt://127.0.0.1:{port}"), "client_id": "pub-retain" },
            "topic": "retained/metrics",
            "qos": 0,
            "retain": true,
        });
        let (ctx, _c, _d) = test_ctx(store, config);
        let outcome = StorageMqtt::new()
            .run(&ctx, Inputs::new().with(METRICS, artifact))
            .await
            .unwrap();
        assert_eq!(
            read_output_metrics(outcome),
            json!({ "published": 1, "failed": 0 })
        );

        // Give the broker a brief moment to store the retained QoS 0 message, then subscribe.
        tokio::time::sleep(Duration::from_millis(50)).await;
        let sub =
            start_subscriber(port, "sub-retain", "retained/metrics", QoS::AtMostOnce, 1).await;
        let received = sub.await.unwrap();
        assert_eq!(received.len(), 1);
        assert!(received[0].retain, "expected retained message");
        assert_eq!(received[0].qos, QoS::AtMostOnce);
        let got: Value = serde_json::from_slice(&received[0].payload).unwrap();
        assert_eq!(got, doc);
    }

    #[tokio::test]
    async fn storage_mqtt_zero_or_multiple_inputs_returns_config_error() {
        let store = Arc::new(MemoryStore::new());
        let ds = put_parquet(&store, ArtifactKind::Dataset, &sample_dataset()).await;
        let feat = put_parquet(&store, ArtifactKind::Features, &sample_dataset()).await;
        let met = put_metrics(&store, &json!({ "a": 1 })).await;
        let cfg = json!({
            "connection": { "url": "mqtt://127.0.0.1:1883", "client_id": "pub-in" },
            "topic": "t/x",
        });

        let block = StorageMqtt::new();
        for inputs in [
            Inputs::new(),
            Inputs::new().with(DATASET, ds.clone()).with(FEATURES, feat),
            Inputs::new().with(DATASET, ds).with(METRICS, met),
        ] {
            let (ctx, _c, _d) = test_ctx(Arc::clone(&store), cfg.clone());
            let err = block.run(&ctx, inputs).await.unwrap_err();
            assert!(
                matches!(err, Error::Config(_)),
                "expected Config, got {err}"
            );
        }
    }

    #[tokio::test]
    async fn storage_mqtt_template_runtime_errors() {
        let store = Arc::new(MemoryStore::new());
        let ds = put_parquet(&store, ArtifactKind::Dataset, &sample_dataset()).await;
        let met = put_metrics(&store, &json!({ "a": 1 })).await;
        let block = StorageMqtt::new();

        // Placeholder with metrics input -> error
        let (ctx, _c, _d) = test_ctx(
            Arc::clone(&store),
            json!({
                "connection": { "url": "mqtt://127.0.0.1:1883", "client_id": "pub-err" },
                "topic": "metrics/{a}",
            }),
        );
        let err = block
            .run(&ctx, Inputs::new().with(METRICS, met))
            .await
            .unwrap_err();
        assert!(matches!(err, Error::Config(_)), "{err}");

        // Unknown column -> error
        let (ctx, _c, _d) = test_ctx(
            Arc::clone(&store),
            json!({
                "connection": { "url": "mqtt://127.0.0.1:1883", "client_id": "pub-err" },
                "topic": "devices/{missing_col}/pred",
            }),
        );
        let err = block
            .run(&ctx, Inputs::new().with(DATASET, ds.clone()))
            .await
            .unwrap_err();
        assert!(matches!(err, Error::Config(_)), "{err}");

        // Null value in placeholder column (`score` is null at row 1) -> error
        let (ctx, _c, _d) = test_ctx(
            Arc::clone(&store),
            json!({
                "connection": { "url": "mqtt://127.0.0.1:1883", "client_id": "pub-err" },
                "topic": "devices/{score}/pred",
            }),
        );
        let err = block
            .run(&ctx, Inputs::new().with(DATASET, ds))
            .await
            .unwrap_err();
        assert!(
            matches!(err, Error::Runtime(ref m) if m.contains("null")),
            "{err}"
        );
    }

    #[tokio::test]
    async fn storage_mqtt_cache_policy_is_uncacheable() {
        let store = Arc::new(MemoryStore::new());
        let (ctx, _c, _d) = test_ctx(
            store,
            json!({
                "connection": { "url": "mqtt://127.0.0.1:1883", "client_id": "pub-cache" },
                "topic": "t/x",
            }),
        );
        assert_eq!(
            StorageMqtt::new().cache_policy(&ctx).await.unwrap(),
            CachePolicy::Uncacheable
        );
    }

    #[tokio::test]
    async fn storage_mqtt_respects_cancellation() {
        let store = Arc::new(MemoryStore::new());
        let met = put_metrics(&store, &json!({ "a": 1 })).await;
        let (ctx, cancel, _d) = test_ctx(
            store,
            json!({
                "connection": { "url": "mqtt://127.0.0.1:1883", "client_id": "pub-cancel" },
                "topic": "t/x",
            }),
        );
        cancel.cancel();
        let err = StorageMqtt::new()
            .run(&ctx, Inputs::new().with(METRICS, met))
            .await
            .unwrap_err();
        assert!(matches!(err, Error::Cancelled), "{err}");
    }

    #[tokio::test]
    async fn storage_mqtt_empty_dataset_succeeds_with_zero_counts() {
        let store = Arc::new(MemoryStore::new());
        let empty = RecordBatch::new_empty(sample_dataset().schema());
        let ds = put_parquet(&store, ArtifactKind::Dataset, &empty).await;
        let (ctx, _c, _d) = test_ctx(
            store,
            json!({
                "connection": { "url": "mqtt://127.0.0.1:1883", "client_id": "pub-empty" },
                "topic": "devices/{device_id}/pred",
            }),
        );
        let outcome = StorageMqtt::new()
            .run(&ctx, Inputs::new().with(DATASET, ds))
            .await
            .unwrap();
        assert_eq!(
            read_output_metrics(outcome),
            json!({ "published": 0, "failed": 0 })
        );
    }

    #[tokio::test]
    async fn storage_mqtt_qos1_puback_timeout_fails_with_both_counts() {
        // Minimal mock MQTT 5 server: sends CONNACK(Success) and swallows all PUBLISH packets
        // without sending PUBACK so the bounded timeout triggers.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 256];
            let _ = socket.read(&mut buf).await;
            // MQTT 5 CONNACK: fixed header 0x20, remaining length 3, flags 0x00, reason 0x00, props len 0x00
            socket
                .write_all(&[0x20, 0x03, 0x00, 0x00, 0x00])
                .await
                .unwrap();
            // Keep connection open and drain incoming PUBLISH packets without acking.
            loop {
                match socket.read(&mut buf).await {
                    Ok(0) | Err(_) => break,
                    Ok(_) => {}
                }
            }
        });

        let store = Arc::new(MemoryStore::new());
        let ds = put_parquet(&store, ArtifactKind::Dataset, &sample_dataset()).await;
        let (ctx, _c, _d) = test_ctx(
            store,
            json!({
                "connection": { "url": format!("mqtt://127.0.0.1:{port}"), "client_id": "pub-timeout" },
                "topic": "devices/{device_id}/pred",
                "qos": 1,
            }),
        );
        let block = StorageMqtt::with_ack_timeout(Duration::from_millis(200));
        let err = block
            .run(&ctx, Inputs::new().with(DATASET, ds))
            .await
            .unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("published: 0") && msg.contains("failed: 3") && msg.contains("PUBACK"),
            "expected PUBACK timeout error naming both counts, got: {msg}"
        );
        server.abort();
    }

    #[tokio::test]
    async fn storage_mqtt_respects_cancellation_in_flight() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 256];
            let _ = socket.read(&mut buf).await;
            socket
                .write_all(&[0x20, 0x03, 0x00, 0x00, 0x00])
                .await
                .unwrap();
            loop {
                match socket.read(&mut buf).await {
                    Ok(0) | Err(_) => break,
                    Ok(_) => {}
                }
            }
        });

        let store = Arc::new(MemoryStore::new());
        let met = put_metrics(&store, &json!({ "a": 1 })).await;
        let (ctx, cancel, _d) = test_ctx(
            store,
            json!({
                "connection": { "url": format!("mqtt://127.0.0.1:{port}"), "client_id": "pub-cancel-inflight" },
                "topic": "t/x",
                "qos": 1,
            }),
        );
        let cancel_trigger = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(50)).await;
            cancel.cancel();
        });
        let block = StorageMqtt::with_ack_timeout(Duration::from_secs(10));
        let err = block
            .run(&ctx, Inputs::new().with(METRICS, met))
            .await
            .unwrap_err();
        assert!(matches!(err, Error::Cancelled), "{err}");
        cancel_trigger.await.unwrap();
        server.abort();
    }

    /// Reads one MQTT 5 packet (assuming single-byte remaining length < 128) and returns
    /// `(packet_type, body)`.
    async fn read_mqtt_packet(socket: &mut tokio::net::TcpStream) -> (u8, Vec<u8>) {
        let mut hdr = [0u8; 2];
        socket.read_exact(&mut hdr).await.unwrap();
        let packet_type = hdr[0] >> 4;
        let len = usize::from(hdr[1]);
        let mut body = vec![0u8; len];
        socket.read_exact(&mut body).await.unwrap();
        (packet_type, body)
    }

    #[tokio::test]
    async fn storage_mqtt_qos1_partial_rejection_fails_with_both_counts() {
        // Mock MQTT 5 server: accepts CONNECT, then reads each PUBLISH packet and replies
        // PUBACK(Success = 0x00) for the first and PUBACK(NotAuthorized = 0x87) for the second.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let (pkt_type, _) = read_mqtt_packet(&mut socket).await;
            assert_eq!(pkt_type, 1, "expected CONNECT");
            // CONNACK(Success)
            socket
                .write_all(&[0x20, 0x03, 0x00, 0x00, 0x00])
                .await
                .unwrap();

            for reason in [0x00_u8, 0x87_u8] {
                let (pkt_type, body) = read_mqtt_packet(&mut socket).await;
                assert_eq!(pkt_type, 3, "expected PUBLISH");
                let topic_len = usize::from(u16::from_be_bytes([body[0], body[1]]));
                let pkid_hi = body[2 + topic_len];
                let pkid_lo = body[3 + topic_len];
                socket
                    .write_all(&[0x40, 0x04, pkid_hi, pkid_lo, reason, 0x00])
                    .await
                    .unwrap();
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        });

        let batch = RecordBatch::try_from_iter([(
            "device_id",
            Arc::new(StringArray::from(vec!["d1", "d2"])) as ArrayRef,
        )])
        .unwrap();
        let store = Arc::new(MemoryStore::new());
        let ds = put_parquet(&store, ArtifactKind::Dataset, &batch).await;
        let (ctx, _c, _d) = test_ctx(
            store,
            json!({
                "connection": { "url": format!("mqtt://127.0.0.1:{port}"), "client_id": "pub-partial" },
                "topic": "devices/{device_id}/pred",
                "qos": 1,
            }),
        );
        let block = StorageMqtt::with_ack_timeout(Duration::from_secs(2));
        let err = block
            .run(&ctx, Inputs::new().with(DATASET, ds))
            .await
            .unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("published: 1") && msg.contains("failed: 1"),
            "expected error naming both counts, got: {msg}"
        );
        server.abort();
    }

    #[test]
    fn storage_mqtt_pipeline_validate_reports_blocks_with_paths() {
        use mallops_core::BlockRegistry;
        use mallops_core::config::PipelineConfig;

        let mut registry = BlockRegistry::new();
        crate::register_std(&mut registry).unwrap();

        let cfg: PipelineConfig = serde_json::from_value(json!({
            "version": 1,
            "name": "mqtt-storage-check",
            "blocks": {
                "pub": {
                    "use": "std/storage.mqtt",
                    "with": {
                        "connection": {
                            "url": "mqtt://127.0.0.1:1883",
                            "client_id": "pub-1",
                        },
                        "topic": "devices/{bad",
                        "qos": 2,
                    }
                }
            }
        }))
        .unwrap();
        let Error::Validation(errs) = cfg.validate(&registry).unwrap_err() else {
            panic!("expected Error::Validation");
        };
        assert!(
            errs.iter().any(|e| e.path.starts_with("blocks.pub.with")),
            "expected blocks.pub.with path, got: {errs:?}"
        );
    }

    #[test]
    fn storage_mqtt_validate_config_accepts_valid_and_rejects_bad() {
        let block = StorageMqtt::new();
        assert_eq!(block.spec().stage, Stage::DataStorage);

        for ok in [
            json!({
                "connection": { "url": "mqtt://127.0.0.1:1883", "client_id": "c1" },
                "topic": "devices/{device_id}/pred",
            }),
            json!({
                "connection": { "url": "mqtts://broker.local", "client_id": "c2" },
                "topic": "metrics/run",
                "qos": 0,
                "retain": true,
            }),
        ] {
            block.validate_config(&ok).unwrap();
        }

        for bad in [
            // Unknown key
            json!({
                "connection": { "url": "mqtt://127.0.0.1", "client_id": "c1" },
                "topic": "a/b",
                "extra": 1,
            }),
            // `${secret:...}` anywhere in with:
            json!({
                "connection": {
                    "url": "mqtts://broker.local",
                    "client_id": "c1",
                    "password_secret": "${secret:MQTT_PW}",
                },
                "topic": "a/b",
            }),
            json!({
                "connection": { "url": "mqtt://127.0.0.1", "client_id": "c1" },
                "topic": "a/${secret:X}",
            }),
            // Literal password key
            json!({
                "connection": {
                    "url": "mqtts://broker.local",
                    "client_id": "c1",
                    "password": "plain",
                },
                "topic": "a/b",
            }),
            // QoS 2
            json!({
                "connection": { "url": "mqtt://127.0.0.1", "client_id": "c1" },
                "topic": "a/b",
                "qos": 2,
            }),
            // Bad templates
            json!({
                "connection": { "url": "mqtt://127.0.0.1", "client_id": "c1" },
                "topic": "",
            }),
            json!({
                "connection": { "url": "mqtt://127.0.0.1", "client_id": "c1" },
                "topic": "devices/{id",
            }),
            json!({
                "connection": { "url": "mqtt://127.0.0.1", "client_id": "c1" },
                "topic": "devices/id}",
            }),
            json!({
                "connection": { "url": "mqtt://127.0.0.1", "client_id": "c1" },
                "topic": "devices/{}/pred",
            }),
            json!({
                "connection": { "url": "mqtt://127.0.0.1", "client_id": "c1" },
                "topic": "devices/{{id}}/pred",
            }),
            json!({
                "connection": { "url": "mqtt://127.0.0.1", "client_id": "c1" },
                "topic": "devices/+/pred",
            }),
            json!({
                "connection": { "url": "mqtt://127.0.0.1", "client_id": "c1" },
                "topic": "devices/#",
            }),
        ] {
            let err = block.validate_config(&bad).unwrap_err();
            assert!(matches!(err, Error::Config(_)), "{bad} -> {err}");
        }
    }
}
