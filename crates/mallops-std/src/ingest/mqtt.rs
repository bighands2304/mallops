//! `std/ingest.mqtt`: bounded read of MQTT 5 topics (QoS 1, persistent session) into a Parquet
//! `dataset` (#36, ADR-0009 D1).

use std::collections::HashSet;
use std::future::Future;
use std::path::Path;
use std::pin::pin;
use std::sync::Arc;
use std::task::Poll;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use arrow_array::types::Date32Type;
use arrow_array::{
    ArrayRef, BooleanArray, Date32Array, Float64Array, Int64Array, RecordBatch,
    RecordBatchIterator, StringArray, TimestampMillisecondArray,
};
use arrow_cast::parse::Parser;
use arrow_schema::{DataType, Field, Schema};
use mallops_core::{
    Block, BlockOutcome, BlockSpec, BoxFuture, CachePolicy, CancelToken, Context, Error, Inputs,
    Stage,
};
use rumqttc::mqttbytes::QoS;
use rumqttc::mqttbytes::v5::{
    ConnectReturnCode, Packet, Publish, RetainForwardRule, SubscribeReasonCode,
};
use rumqttc::{
    AckMode, AsyncClient, Event, EventLoop, IncomingPacketSizeLimit, ManualAck, Outgoing,
    PersistedAckMode, PersistedSession, SessionStore, SessionStoreError, SessionStoreKey,
    SubscribeFilterInput, ValidatedTopicFilter,
};
use serde::Deserialize;
use tokio::time::Instant;

use super::{
    Column, ColumnType, DATA_FILE, OUTPUT, blocking, dataset_outcome, dataset_port, parse_config,
    parse_rfc3339_ms, write_parquet,
};
use crate::mqtt::Connection;

const DEFAULT_MAX_PAYLOAD_BYTES: u64 = 1024 * 1024; // 1 MiB
const MIN_DECODER_PACKET_LIMIT: u64 = 4 * 1024 * 1024; // 4 MiB so oversized payloads are classified cleanly
const PACKET_HEADER_HEADROOM: u64 = 64 * 1024;
const RESERVED_COLUMNS: [&str; 3] = ["topic", "timestamp", "qos"];
const CLIENT_CHANNEL_CAPACITY: usize = 64;
const ACK_WINDOW: usize = 32;
const INFLIGHT_STALL_TIMEOUT: Duration = Duration::from_secs(60);
const ACK_FLUSH_TIMEOUT: Duration = Duration::from_secs(30);
const DISCONNECT_FLUSH_TIMEOUT: Duration = Duration::from_secs(5);

const fn default_max_payload_bytes() -> u64 {
    DEFAULT_MAX_PAYLOAD_BYTES
}

/// How to handle invalid MQTT messages (oversized, non-UTF-8, or failing schema typing).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "lowercase")]
enum OnInvalid {
    /// Fail the block without acknowledging the batch so the broker redelivers it.
    #[default]
    Fail,
    /// Acknowledge and drop invalid messages, logging only the skipped count.
    Skip,
}

#[derive(Debug, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
struct Config {
    /// MQTT 5 broker connection settings.
    connection: Connection,
    /// MQTT topic filters to subscribe to at QoS 1 (at least one).
    topics: Vec<String>,
    /// Stop after receiving this many messages (at least 1).
    #[cfg_attr(feature = "schema", schemars(range(min = 1)))]
    max_messages: Option<u64>,
    /// Stop after this many seconds from subscribing (at least 1).
    #[cfg_attr(feature = "schema", schemars(range(min = 1)))]
    max_duration_secs: Option<u64>,
    /// Stop after this many seconds with no incoming message (at least 1).
    #[cfg_attr(feature = "schema", schemars(range(min = 1)))]
    idle_timeout_secs: Option<u64>,
    /// Maximum accepted payload size in bytes (default 1 MiB; at least 1).
    #[serde(default = "default_max_payload_bytes")]
    #[cfg_attr(feature = "schema", schemars(range(min = 1)))]
    max_payload_bytes: u64,
    /// Optional JSON payload schema; when omitted, UTF-8 payloads are stored in a `payload` column.
    schema: Option<Vec<Column>>,
    /// How to handle invalid messages: `fail` (default) or `skip`.
    #[serde(default)]
    on_invalid: OnInvalid,
}

impl Config {
    fn parse(config: &serde_json::Value) -> Result<(Self, Vec<ValidatedTopicFilter>), Error> {
        let cfg: Self = parse_config(config)?;
        cfg.connection.validate()?;

        if cfg.topics.is_empty() {
            return Err(Error::Config("`topics` must not be empty".into()));
        }
        let mut filters = Vec::with_capacity(cfg.topics.len());
        for topic in &cfg.topics {
            let filter = ValidatedTopicFilter::new(topic.clone())
                .map_err(|e| Error::Config(format!("invalid MQTT topic filter `{topic}`: {e}")))?;
            filters.push(filter);
        }

        if cfg.max_messages.is_none()
            && cfg.max_duration_secs.is_none()
            && cfg.idle_timeout_secs.is_none()
        {
            return Err(Error::Config(
                "at least one bound (`max_messages`, `max_duration_secs` or `idle_timeout_secs`) is required"
                    .into(),
            ));
        }
        if cfg.max_messages == Some(0) {
            return Err(Error::Config("`max_messages` must be at least 1".into()));
        }
        if cfg.max_duration_secs == Some(0) {
            return Err(Error::Config(
                "`max_duration_secs` must be at least 1".into(),
            ));
        }
        if cfg.idle_timeout_secs == Some(0) {
            return Err(Error::Config(
                "`idle_timeout_secs` must be at least 1".into(),
            ));
        }
        if cfg.max_payload_bytes == 0 {
            return Err(Error::Config(
                "`max_payload_bytes` must be at least 1".into(),
            ));
        }

        if let Some(cols) = &cfg.schema {
            if cols.is_empty() {
                return Err(Error::Config("`schema` must not be empty when set".into()));
            }
            let mut seen = HashSet::with_capacity(cols.len());
            for col in cols {
                if col.name.is_empty() {
                    return Err(Error::Config(
                        "`schema` column name must not be empty".into(),
                    ));
                }
                if RESERVED_COLUMNS.contains(&col.name.as_str()) {
                    return Err(Error::Config(format!(
                        "`schema` column name `{}` is reserved (`topic`, `timestamp`, `qos`)",
                        col.name
                    )));
                }
                if !seen.insert(col.name.as_str()) {
                    return Err(Error::Config(format!(
                        "duplicate column `{}` in `schema`",
                        col.name
                    )));
                }
            }
        }

        Ok((cfg, filters))
    }
}

enum TypedColumn {
    Bool(Vec<Option<bool>>),
    Int64(Vec<Option<i64>>),
    Float64(Vec<Option<f64>>),
    String(Vec<Option<String>>),
    Date32(Vec<Option<i32>>),
    Timestamp(Vec<Option<i64>>),
}

enum TypedValue {
    Bool(Option<bool>),
    Int64(Option<i64>),
    Float64(Option<f64>),
    String(Option<String>),
    Date32(Option<i32>),
    Timestamp(Option<i64>),
}

impl TypedColumn {
    fn new(ty: ColumnType) -> Self {
        match ty {
            ColumnType::Bool => Self::Bool(Vec::new()),
            ColumnType::Int64 => Self::Int64(Vec::new()),
            ColumnType::Float64 => Self::Float64(Vec::new()),
            ColumnType::String => Self::String(Vec::new()),
            ColumnType::Date32 => Self::Date32(Vec::new()),
            ColumnType::Timestamp => Self::Timestamp(Vec::new()),
        }
    }

    fn push(&mut self, value: TypedValue) {
        match (self, value) {
            (Self::Bool(v), TypedValue::Bool(x)) => v.push(x),
            (Self::Int64(v), TypedValue::Int64(x)) => v.push(x),
            (Self::Float64(v), TypedValue::Float64(x)) => v.push(x),
            (Self::String(v), TypedValue::String(x)) => v.push(x),
            (Self::Date32(v), TypedValue::Date32(x)) => v.push(x),
            (Self::Timestamp(v), TypedValue::Timestamp(x)) => v.push(x),
            _ => unreachable!("TypedValue variant always matches TypedColumn"),
        }
    }

    fn into_array(self) -> ArrayRef {
        match self {
            Self::Bool(v) => Arc::new(BooleanArray::from(v)),
            Self::Int64(v) => Arc::new(Int64Array::from(v)),
            Self::Float64(v) => Arc::new(Float64Array::from(v)),
            Self::String(v) => Arc::new(StringArray::from(v)),
            Self::Date32(v) => Arc::new(Date32Array::from(v)),
            Self::Timestamp(v) => Arc::new(TimestampMillisecondArray::from(v).with_timezone("UTC")),
        }
    }
}

enum PayloadBuffer {
    Raw(Vec<String>),
    Typed {
        schema: Vec<Column>,
        columns: Vec<TypedColumn>,
    },
}

struct RowBuffer {
    topics: Vec<String>,
    timestamps: Vec<i64>,
    qos: Vec<i64>,
    payload: PayloadBuffer,
}

impl RowBuffer {
    fn new(schema: Option<Vec<Column>>) -> Self {
        let payload = match schema {
            None => PayloadBuffer::Raw(Vec::new()),
            Some(cols) => {
                let columns = cols.iter().map(|c| TypedColumn::new(c.ty)).collect();
                PayloadBuffer::Typed {
                    schema: cols,
                    columns,
                }
            }
        };
        Self {
            topics: Vec::new(),
            timestamps: Vec::new(),
            qos: Vec::new(),
            payload,
        }
    }

    /// Validates and appends one message; leaves the buffer untouched if the message is invalid.
    /// Error strings never include raw payload contents.
    fn push(
        &mut self,
        publish: &Publish,
        received_at_ms: i64,
        max_payload_bytes: u64,
    ) -> Result<(), String> {
        if publish.payload.len() as u64 > max_payload_bytes {
            return Err(format!(
                "MQTT message payload ({} bytes) exceeds max_payload_bytes ({max_payload_bytes})",
                publish.payload.len()
            ));
        }
        let topic = std::str::from_utf8(&publish.topic)
            .map_err(|_| "MQTT message topic is not valid UTF-8".to_owned())?;

        match &mut self.payload {
            PayloadBuffer::Raw(payloads) => {
                let text = std::str::from_utf8(&publish.payload)
                    .map_err(|_| "MQTT message payload is not valid UTF-8".to_owned())?;
                payloads.push(text.to_owned());
            }
            PayloadBuffer::Typed { schema, columns } => {
                let value: serde_json::Value = serde_json::from_slice(&publish.payload)
                    .map_err(|_| "MQTT message payload is not valid JSON".to_owned())?;
                let Some(obj) = value.as_object() else {
                    return Err("MQTT message payload is not a JSON object".to_owned());
                };
                let mut row = Vec::with_capacity(schema.len());
                for col in schema.iter() {
                    row.push(parse_json_field(col, obj.get(&col.name))?);
                }
                for (col_buf, val) in columns.iter_mut().zip(row) {
                    col_buf.push(val);
                }
            }
        }

        self.topics.push(topic.to_owned());
        self.timestamps.push(received_at_ms);
        self.qos.push(qos_to_i64(publish.qos));
        Ok(())
    }

    fn into_batch(self) -> Result<RecordBatch, Error> {
        let mut fields = vec![
            Field::new("topic", DataType::Utf8, false),
            Field::new("timestamp", ColumnType::Timestamp.data_type(), false),
            Field::new("qos", DataType::Int64, false),
        ];
        let mut arrays: Vec<ArrayRef> = vec![
            Arc::new(StringArray::from(self.topics)),
            Arc::new(TimestampMillisecondArray::from(self.timestamps).with_timezone("UTC")),
            Arc::new(Int64Array::from(self.qos)),
        ];

        match self.payload {
            PayloadBuffer::Raw(payloads) => {
                fields.push(Field::new("payload", DataType::Utf8, false));
                arrays.push(Arc::new(StringArray::from(payloads)));
            }
            PayloadBuffer::Typed { schema, columns } => {
                for (col, buf) in schema.into_iter().zip(columns) {
                    fields.push(Field::new(&col.name, col.ty.data_type(), true));
                    arrays.push(buf.into_array());
                }
            }
        }

        RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays)
            .map_err(|e| Error::Runtime(format!("failed to build MQTT dataset batch: {e}")))
    }
}

fn parse_json_field(col: &Column, value: Option<&serde_json::Value>) -> Result<TypedValue, String> {
    let val = match value {
        None | Some(serde_json::Value::Null) => {
            return Ok(match col.ty {
                ColumnType::Bool => TypedValue::Bool(None),
                ColumnType::Int64 => TypedValue::Int64(None),
                ColumnType::Float64 => TypedValue::Float64(None),
                ColumnType::String => TypedValue::String(None),
                ColumnType::Date32 => TypedValue::Date32(None),
                ColumnType::Timestamp => TypedValue::Timestamp(None),
            });
        }
        Some(v) => v,
    };

    let bad = |expected: &str| {
        format!(
            "MQTT message field `{}` does not match expected type {expected}",
            col.name
        )
    };

    Ok(match col.ty {
        ColumnType::Bool => TypedValue::Bool(Some(val.as_bool().ok_or_else(|| bad("bool"))?)),
        ColumnType::Int64 => TypedValue::Int64(Some(val.as_i64().ok_or_else(|| bad("int64"))?)),
        ColumnType::Float64 => TypedValue::Float64(Some(
            val.as_f64()
                .filter(|f| f.is_finite())
                .ok_or_else(|| bad("float64"))?,
        )),
        ColumnType::String => {
            TypedValue::String(Some(val.as_str().ok_or_else(|| bad("string"))?.to_owned()))
        }
        ColumnType::Date32 => TypedValue::Date32(Some(
            val.as_str()
                .and_then(parse_iso_date32)
                .ok_or_else(|| bad("date32 (YYYY-MM-DD)"))?,
        )),
        ColumnType::Timestamp => TypedValue::Timestamp(Some(
            val.as_str()
                .and_then(parse_rfc3339_ms)
                .ok_or_else(|| bad("timestamp (RFC 3339)"))?,
        )),
    })
}

fn parse_iso_date32(s: &str) -> Option<i32> {
    let bytes = s.as_bytes();
    if bytes.len() != 10
        || bytes[4] != b'-'
        || bytes[7] != b'-'
        || !bytes[0..4].iter().all(u8::is_ascii_digit)
        || !bytes[5..7].iter().all(u8::is_ascii_digit)
        || !bytes[8..10].iter().all(u8::is_ascii_digit)
    {
        return None;
    }
    Date32Type::parse(s)
}

fn qos_to_i64(qos: QoS) -> i64 {
    match qos {
        QoS::AtMostOnce => 0,
        QoS::AtLeastOnce => 1,
        QoS::ExactlyOnce => 2,
    }
}

/// MQTT 5 topic filter matching (including `$share/<group>/<filter>` shared subscriptions).
fn topic_matches_filter(topic: &str, raw_filter: &str) -> bool {
    let filter = raw_filter
        .strip_prefix("$share/")
        .and_then(|rest| rest.split_once('/'))
        .map_or(raw_filter, |(_, f)| f);
    if topic.starts_with('$') && (filter.starts_with('+') || filter.starts_with('#')) {
        return false;
    }
    let mut topic_levels = topic.split('/');
    let mut filter_levels = filter.split('/');
    loop {
        match (filter_levels.next(), topic_levels.next()) {
            (Some("#"), _) => return true,
            (Some("+"), Some(_)) => {}
            (Some(fl), Some(tl)) if fl == tl => {}
            (None, None) => return true,
            _ => return false,
        }
    }
}

fn now_utc_ms() -> i64 {
    let dur = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    i64::try_from(dur.as_millis()).unwrap_or(i64::MAX)
}

/// Polls the MQTT event loop while checking `cancel` and an optional `deadline`.
///
/// Returns `Ok(Some(event))` for the next MQTT event, `Ok(None)` when `deadline` elapses,
/// `Err(Error::Cancelled)` if cancelled, or `Err(Error::Runtime(_))` on a connection error.
async fn poll_event(
    eventloop: &mut EventLoop,
    cancel: &CancelToken,
    deadline: Option<Instant>,
) -> Result<Option<Event>, Error> {
    if cancel.is_cancelled() {
        return Err(Error::Cancelled);
    }
    let mut cancelled = pin!(cancel.cancelled());
    let mut polled = pin!(eventloop.poll());
    let mut sleep = pin!(async {
        match deadline {
            Some(at) => tokio::time::sleep_until(at).await,
            None => std::future::pending().await,
        }
    });
    std::future::poll_fn(|cx| {
        if cancelled.as_mut().poll(cx).is_ready() {
            return Poll::Ready(Err(Error::Cancelled));
        }
        if let Poll::Ready(ev) = polled.as_mut().poll(cx) {
            return Poll::Ready(
                ev.map(Some)
                    .map_err(|e| Error::Runtime(format!("MQTT connection error: {e}"))),
            );
        }
        if sleep.as_mut().poll(cx).is_ready() {
            return Poll::Ready(Ok(None));
        }
        Poll::Pending
    })
    .await
}

/// Sends every manual PUBACK in bounded batches (so the client channel never fills and deadlocks),
/// polls until every PUBACK is flushed on the wire, then disconnects cleanly.
///
/// The Parquet draft is already complete when this runs: any flush error or timeout is logged as a
/// warning and does not fail the block (at-least-once: unacknowledged messages may be redelivered,
/// whereas failing after partial acks would lose the already-acknowledged ones).
async fn flush_acks_and_disconnect(
    client: &AsyncClient,
    eventloop: &mut EventLoop,
    pending_acks: Vec<ManualAck>,
) {
    let total = pending_acks.len();
    let mut iter = pending_acks.into_iter();
    let mut sent = 0usize;
    let mut flushed = 0usize;
    let mut clean = true;

    if total > 0 {
        let deadline = Instant::now() + ACK_FLUSH_TIMEOUT;
        while flushed < total {
            while sent - flushed < ACK_WINDOW {
                let Some(ack) = iter.next() else {
                    break;
                };
                if let Err(e) = client.manual_ack(ack).await {
                    tracing::warn!(
                        flushed,
                        total,
                        error = %e,
                        "std/ingest.mqtt failed to enqueue PUBACK; unacknowledged messages may be redelivered"
                    );
                    clean = false;
                    break;
                }
                sent += 1;
            }
            if !clean {
                break;
            }
            match tokio::time::timeout_at(deadline, eventloop.poll()).await {
                Ok(Ok(Event::Outgoing(Outgoing::PubAck(_)))) => {
                    flushed += 1;
                }
                Ok(Ok(_)) => {}
                Ok(Err(e)) => {
                    tracing::warn!(
                        flushed,
                        total,
                        error = %e,
                        "std/ingest.mqtt error while flushing PUBACKs; unacknowledged messages may be redelivered"
                    );
                    clean = false;
                    break;
                }
                Err(_) => {
                    tracing::warn!(
                        flushed,
                        total,
                        "std/ingest.mqtt timed out flushing PUBACKs; unacknowledged messages may be redelivered"
                    );
                    clean = false;
                    break;
                }
            }
        }
    }

    if clean && client.disconnect().await.is_ok() {
        let disc_deadline = Instant::now() + DISCONNECT_FLUSH_TIMEOUT;
        while let Ok(Ok(ev)) = tokio::time::timeout_at(disc_deadline, eventloop.poll()).await {
            if matches!(ev, Event::Outgoing(Outgoing::Disconnect)) {
                break;
            }
        }
    }
}

/// Stateless [`SessionStore`] for subscriber-only QoS 1 persistent sessions.
///
/// `rumqttc-v5-next` rejects outbound `SUBSCRIBE` packets under `AllowBrokerOnly` when no local
/// checkpoint exists (to prevent packet-ID collisions with in-flight outbound QoS 1/2 publishes).
/// `std/ingest.mqtt` never publishes, so an empty checkpoint is exact and lets resumed runs
/// subscribe to updated `topics` filters cleanly.
#[derive(Debug)]
struct SubscriberSessionStore(Option<u32>);

type SessionFuture<'a, T> =
    std::pin::Pin<Box<dyn Future<Output = Result<T, SessionStoreError>> + Send + 'a>>;

impl SessionStore for SubscriberSessionStore {
    fn load<'a>(&'a self, key: &'a SessionStoreKey) -> SessionFuture<'a, Option<PersistedSession>> {
        let session = PersistedSession {
            format_version: 1,
            client_id: key.client_id().to_owned(),
            clean_start: false,
            session_expiry_interval: self.0,
            outgoing_inflight_upper_limit: None,
            ack_mode: PersistedAckMode::Manual,
            last_pkid: 0,
            last_puback: 0,
            replay: Vec::new(),
            incoming_qos2: Vec::new(),
        };
        Box::pin(async move { Ok(Some(session)) })
    }

    fn save<'a>(
        &'a self,
        _key: &'a SessionStoreKey,
        _session: &'a PersistedSession,
    ) -> SessionFuture<'a, ()> {
        Box::pin(async { Ok(()) })
    }

    fn clear<'a>(&'a self, _key: &'a SessionStoreKey) -> SessionFuture<'a, ()> {
        Box::pin(async { Ok(()) })
    }
}

/// `std/ingest.mqtt` block.
pub(crate) struct IngestMqtt {
    spec: BlockSpec,
    stall_timeout: Duration,
}

impl IngestMqtt {
    pub(crate) fn new() -> Self {
        Self::with_stall_timeout(INFLIGHT_STALL_TIMEOUT)
    }

    fn with_stall_timeout(stall_timeout: Duration) -> Self {
        let spec =
            BlockSpec::new("std/ingest.mqtt", "0.2.0", Stage::Ingest).with_output(dataset_port());
        #[cfg(feature = "schema")]
        let spec = spec.with_config_schema(crate::schema_of::<Config>());
        Self {
            spec,
            stall_timeout,
        }
    }
}

impl Block for IngestMqtt {
    fn spec(&self) -> &BlockSpec {
        &self.spec
    }

    fn validate_config(&self, config: &serde_json::Value) -> Result<(), Error> {
        Config::parse(config).map(|_| ())
    }

    fn cache_policy<'a>(&'a self, _ctx: &'a Context) -> BoxFuture<'a, Result<CachePolicy, Error>> {
        Box::pin(async { Ok(CachePolicy::Uncacheable) })
    }

    fn run<'a>(
        &'a self,
        ctx: &'a Context,
        _inputs: Inputs,
    ) -> BoxFuture<'a, Result<BlockOutcome, Error>> {
        Box::pin(async move {
            let cancel = ctx.cancel();
            if cancel.is_cancelled() {
                return Err(Error::Cancelled);
            }

            let (cfg, filters) = Config::parse(ctx.config())?;
            let mut opts = cfg.connection.options(ctx, true)?;
            opts.set_ack_mode(AckMode::Manual);
            opts.set_session_store(SubscriberSessionStore(opts.session_expiry_interval()));
            let decoder_limit = cfg
                .max_payload_bytes
                .saturating_add(PACKET_HEADER_HEADROOM)
                .max(MIN_DECODER_PACKET_LIMIT)
                .min(u64::from(u32::MAX)) as u32;
            opts.set_incoming_packet_size_limit(IncomingPacketSizeLimit::Bytes(decoder_limit));

            let capacity = CLIENT_CHANNEL_CAPACITY.max(filters.len().saturating_add(16));
            let (client, mut eventloop) = AsyncClient::builder(opts).capacity(capacity).build();

            // 1. Wait for CONNACK.
            loop {
                match poll_event(&mut eventloop, cancel, None).await? {
                    Some(Event::Incoming(Packet::ConnAck(ack))) => {
                        if ack.code != ConnectReturnCode::Success {
                            return Err(Error::Runtime(format!(
                                "MQTT broker rejected connection: {:?}",
                                ack.code
                            )));
                        }
                        break;
                    }
                    Some(Event::Incoming(Packet::Disconnect(d))) => {
                        return Err(Error::Runtime(format!(
                            "MQTT broker disconnected during connect: {:?}",
                            d.reason_code
                        )));
                    }
                    Some(_) => {}
                    None => unreachable!("no deadline during connect"),
                }
            }

            // 2. Subscribe to every configured topic filter at QoS 1.
            let sub_inputs: Vec<SubscribeFilterInput> = filters
                .into_iter()
                .map(|f| {
                    SubscribeFilterInput::validated(f, QoS::AtLeastOnce)
                        .retain_forward_rule(RetainForwardRule::OnNewSubscribe)
                })
                .collect();
            client
                .subscribe_many(sub_inputs)
                .await
                .map_err(|e| Error::Runtime(format!("MQTT subscribe failed: {e}")))?;

            // 3. Read messages until the first bound (max_messages, max_duration_secs,
            //    idle_timeout_secs) is reached or cancellation fires.
            //    Initialize deadlines at subscribe time (and refresh on SubAck if no messages
            //    arrived yet) so a broker that omits SubAck on a resumed session cannot stall.
            let mut rows = RowBuffer::new(cfg.schema);
            let mut pending_acks: Vec<ManualAck> = Vec::new();
            let mut received: u64 = 0;
            let mut skipped: u64 = 0;
            let mut unmatched: u64 = 0;
            let mut subscribed = false;
            let sub_start = Instant::now();
            let mut duration_deadline = cfg
                .max_duration_secs
                .map(|secs| sub_start + Duration::from_secs(secs));
            let mut idle_deadline = cfg
                .idle_timeout_secs
                .map(|secs| sub_start + Duration::from_secs(secs));
            let has_time_bound = duration_deadline.is_some() || idle_deadline.is_some();
            let mut stall_deadline: Option<Instant> = None;

            loop {
                let deadline = [duration_deadline, idle_deadline, stall_deadline]
                    .into_iter()
                    .flatten()
                    .min();

                match poll_event(&mut eventloop, cancel, deadline).await? {
                    None => {
                        if !has_time_bound && stall_deadline.is_some() {
                            tracing::warn!(
                                received,
                                pending_acks = pending_acks.len(),
                                stall_timeout_secs = self.stall_timeout.as_secs(),
                                "std/ingest.mqtt closing batch after stall with unacknowledged messages; broker in-flight window may be full"
                            );
                        }
                        break;
                    }
                    Some(Event::Incoming(Packet::SubAck(suback))) => {
                        for code in suback.return_codes {
                            if !matches!(code, SubscribeReasonCode::Success(_)) {
                                return Err(Error::Runtime(format!(
                                    "MQTT broker rejected subscription: {code:?}"
                                )));
                            }
                        }
                        if !subscribed {
                            subscribed = true;
                            if received == 0 {
                                let now = Instant::now();
                                if let Some(secs) = cfg.max_duration_secs {
                                    duration_deadline = Some(now + Duration::from_secs(secs));
                                }
                                if let Some(secs) = cfg.idle_timeout_secs {
                                    idle_deadline = Some(now + Duration::from_secs(secs));
                                }
                            }
                        }
                    }
                    Some(Event::Incoming(Packet::Publish(publish))) => {
                        if let Ok(topic) = std::str::from_utf8(&publish.topic)
                            && !cfg.topics.iter().any(|f| topic_matches_filter(topic, f))
                        {
                            if let Some(ack) = client.prepare_ack(&publish) {
                                pending_acks.push(ack);
                            }
                            unmatched += 1;
                            if !has_time_bound && !pending_acks.is_empty() {
                                stall_deadline = Some(Instant::now() + self.stall_timeout);
                            }
                            continue;
                        }
                        let received_at_ms = now_utc_ms();
                        if let Err(reason) =
                            rows.push(&publish, received_at_ms, cfg.max_payload_bytes)
                        {
                            match cfg.on_invalid {
                                OnInvalid::Fail => return Err(Error::Runtime(reason)),
                                OnInvalid::Skip => skipped += 1,
                            }
                        }
                        if let Some(ack) = client.prepare_ack(&publish) {
                            pending_acks.push(ack);
                        }
                        received += 1;
                        if let Some(secs) = cfg.idle_timeout_secs {
                            idle_deadline = Some(Instant::now() + Duration::from_secs(secs));
                        }
                        if !has_time_bound && !pending_acks.is_empty() {
                            stall_deadline = Some(Instant::now() + self.stall_timeout);
                        }
                        if cfg.max_messages.is_some_and(|max| received >= max) {
                            break;
                        }
                    }
                    Some(Event::Incoming(Packet::Disconnect(d))) => {
                        return Err(Error::Runtime(format!(
                            "MQTT broker disconnected: {:?}",
                            d.reason_code
                        )));
                    }
                    Some(_) => {}
                }
            }

            if cancel.is_cancelled() {
                return Err(Error::Cancelled);
            }

            // 4. Write the Parquet draft BEFORE acknowledging any QoS 1 messages.
            let batch = rows.into_batch()?;
            let out = ctx.workdir().join(DATA_FILE);
            let cancel_clone = cancel.clone();
            blocking(move || {
                let schema = batch.schema();
                let iter = RecordBatchIterator::new([Ok(batch)], schema);
                write_parquet(iter, &out, Path::new("mqtt"), &cancel_clone)?;
                Ok(())
            })
            .await?;

            if cancel.is_cancelled() {
                return Err(Error::Cancelled);
            }

            // 5. Acknowledge every processed QoS 1 message, flush PUBACKs, disconnect cleanly.
            flush_acks_and_disconnect(&client, &mut eventloop, pending_acks).await;

            if skipped > 0 {
                tracing::warn!(skipped, "std/ingest.mqtt skipped invalid MQTT messages");
            }
            if unmatched > 0 {
                tracing::warn!(
                    unmatched,
                    "std/ingest.mqtt dropped messages outside configured `topics`"
                );
            }

            Ok(dataset_outcome(ctx.workdir().join(DATA_FILE), OUTPUT))
        })
    }
}

#[cfg(test)]
mod tests {
    use std::fs::File;
    use std::path::PathBuf;
    use std::sync::{Arc, Mutex};

    use ::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use arrow_array::RecordBatch;
    use arrow_array::cast::AsArray;
    use arrow_array::types::{Date32Type, Float64Type, Int64Type, TimestampMillisecondType};
    use arrow_schema::TimeUnit;
    use mallops_core::config::PipelineConfig;
    use mallops_core::{
        BlockRegistry, CancelSource, Context, DraftPayload, MemorySecretProvider, MemoryStore,
        RunId,
    };
    use rumqttc::{MqttOptions, PublishOptions};
    use serde_json::{Value, json};

    use super::*;
    use crate::mqtt::test_broker;

    fn make_ctx(workdir: PathBuf, config: Value) -> (Context, CancelSource) {
        let cancel = CancelSource::new();
        let ctx = Context::new(
            RunId::new(),
            workdir,
            Arc::new(MemoryStore::new()),
            config,
            cancel.token(),
            Arc::new(MemorySecretProvider::default()),
        );
        (ctx, cancel)
    }

    fn read_parquet(path: &Path) -> (Arc<Schema>, RecordBatch) {
        let file = File::open(path).unwrap();
        let builder = ParquetRecordBatchReaderBuilder::try_new(file).unwrap();
        let schema = builder.schema().clone();
        let mut batches: Vec<RecordBatch> =
            builder.build().unwrap().collect::<Result<_, _>>().unwrap();
        let batch = if batches.is_empty() {
            RecordBatch::new_empty(schema.clone())
        } else {
            assert_eq!(batches.len(), 1);
            batches.remove(0)
        };
        (schema, batch)
    }

    /// Publishes `(topic, payload)` pairs at QoS 1 to the in-process broker on `port` and waits
    /// for every `PUBACK` before disconnecting.
    async fn publish_qos1(port: u16, client_id: &str, messages: Vec<(&str, Vec<u8>)>) {
        let mut opts = MqttOptions::new(client_id, ("127.0.0.1", port));
        opts.set_clean_start(true);
        let (client, mut el) = AsyncClient::builder(opts)
            .capacity(messages.len().max(16) + 8)
            .build();
        let expected = messages.len();
        for (topic, payload) in messages {
            client
                .publish(topic, payload, PublishOptions::new(QoS::AtLeastOnce))
                .await
                .unwrap();
        }
        let mut acks = 0;
        let deadline = Instant::now() + Duration::from_secs(5);
        while acks < expected {
            let ev = tokio::time::timeout_at(deadline, el.poll())
                .await
                .expect("publisher puback timeout")
                .expect("publisher poll error");
            if matches!(ev, Event::Incoming(Packet::PubAck(_))) {
                acks += 1;
            }
        }
        let _ = client.disconnect().await;
        let disc_deadline = Instant::now() + Duration::from_secs(1);
        while let Ok(Ok(ev)) = tokio::time::timeout_at(disc_deadline, el.poll()).await {
            if matches!(ev, Event::Outgoing(Outgoing::Disconnect)) {
                break;
            }
        }
    }

    fn base_config(port: u16, client_id: &str) -> Value {
        json!({
            "connection": {
                "url": format!("mqtt://127.0.0.1:{port}"),
                "client_id": client_id,
            },
            "topics": ["sensors/+"],
        })
    }

    #[test]
    fn ingest_mqtt_validate_config_rules_and_error_paths() {
        let block = IngestMqtt::new();

        // Valid minimal configs (each bound alone).
        for bound in [
            json!({ "max_messages": 10 }),
            json!({ "max_duration_secs": 5 }),
            json!({ "idle_timeout_secs": 2 }),
        ] {
            let mut cfg = base_config(1883, "c1");
            cfg.as_object_mut()
                .unwrap()
                .extend(bound.as_object().unwrap().clone());
            block.validate_config(&cfg).unwrap();
        }

        // Invalid configs.
        let cases: &[(&str, Value)] = &[
            ("missing bounds", base_config(1883, "c1")),
            (
                "empty topics",
                json!({
                    "connection": { "url": "mqtt://127.0.0.1:1883", "client_id": "c1" },
                    "topics": [],
                    "max_messages": 1,
                }),
            ),
            (
                "invalid topic filter (# mid-level)",
                json!({
                    "connection": { "url": "mqtt://127.0.0.1:1883", "client_id": "c1" },
                    "topics": ["sensors/#/temp"],
                    "max_messages": 1,
                }),
            ),
            (
                "invalid topic filter (+ attached)",
                json!({
                    "connection": { "url": "mqtt://127.0.0.1:1883", "client_id": "c1" },
                    "topics": ["sensors/a+"],
                    "max_messages": 1,
                }),
            ),
            (
                "zero max_messages",
                json!({
                    "connection": { "url": "mqtt://127.0.0.1:1883", "client_id": "c1" },
                    "topics": ["sensors/+"],
                    "max_messages": 0,
                }),
            ),
            (
                "zero max_duration_secs",
                json!({
                    "connection": { "url": "mqtt://127.0.0.1:1883", "client_id": "c1" },
                    "topics": ["sensors/+"],
                    "max_duration_secs": 0,
                }),
            ),
            (
                "zero idle_timeout_secs",
                json!({
                    "connection": { "url": "mqtt://127.0.0.1:1883", "client_id": "c1" },
                    "topics": ["sensors/+"],
                    "idle_timeout_secs": 0,
                }),
            ),
            (
                "zero max_payload_bytes",
                json!({
                    "connection": { "url": "mqtt://127.0.0.1:1883", "client_id": "c1" },
                    "topics": ["sensors/+"],
                    "max_messages": 1,
                    "max_payload_bytes": 0,
                }),
            ),
            (
                "unknown top-level key (qos not exposed)",
                json!({
                    "connection": { "url": "mqtt://127.0.0.1:1883", "client_id": "c1" },
                    "topics": ["sensors/+"],
                    "max_messages": 1,
                    "qos": 1,
                }),
            ),
            (
                "literal password rejected",
                json!({
                    "connection": {
                        "url": "mqtt://127.0.0.1:1883",
                        "client_id": "c1",
                        "password": "literal-password",
                    },
                    "topics": ["sensors/+"],
                    "max_messages": 1,
                }),
            ),
            (
                "${secret:} rejected",
                json!({
                    "connection": {
                        "url": "mqtt://127.0.0.1:1883",
                        "client_id": "c1",
                        "password_secret": "${secret:MQTT_PW}",
                    },
                    "topics": ["sensors/+"],
                    "max_messages": 1,
                }),
            ),
            (
                "reserved column topic",
                json!({
                    "connection": { "url": "mqtt://127.0.0.1:1883", "client_id": "c1" },
                    "topics": ["sensors/+"],
                    "max_messages": 1,
                    "schema": [{ "name": "topic", "type": "string" }],
                }),
            ),
            (
                "reserved column timestamp",
                json!({
                    "connection": { "url": "mqtt://127.0.0.1:1883", "client_id": "c1" },
                    "topics": ["sensors/+"],
                    "max_messages": 1,
                    "schema": [{ "name": "timestamp", "type": "timestamp" }],
                }),
            ),
            (
                "reserved column qos",
                json!({
                    "connection": { "url": "mqtt://127.0.0.1:1883", "client_id": "c1" },
                    "topics": ["sensors/+"],
                    "max_messages": 1,
                    "schema": [{ "name": "qos", "type": "int64" }],
                }),
            ),
            (
                "duplicate schema column",
                json!({
                    "connection": { "url": "mqtt://127.0.0.1:1883", "client_id": "c1" },
                    "topics": ["sensors/+"],
                    "max_messages": 1,
                    "schema": [
                        { "name": "x", "type": "int64" },
                        { "name": "x", "type": "float64" },
                    ],
                }),
            ),
            (
                "empty schema list",
                json!({
                    "connection": { "url": "mqtt://127.0.0.1:1883", "client_id": "c1" },
                    "topics": ["sensors/+"],
                    "max_messages": 1,
                    "schema": [],
                }),
            ),
        ];

        for (label, cfg) in cases {
            let err = block.validate_config(cfg).unwrap_err();
            assert!(
                matches!(err, Error::Config(_)),
                "{label}: expected Error::Config, got {err:?}"
            );
        }

        // Verify pipeline validation reports `blocks.<id>.with...` paths.
        let mut registry = BlockRegistry::new();
        registry.register(Arc::new(IngestMqtt::new())).unwrap();
        for yaml in [
            "\
version: 1
name: mqtt-missing-bounds
blocks:
  src:
    use: std/ingest.mqtt
    with:
      connection: { url: mqtt://127.0.0.1:1883, client_id: c1 }
      topics: [sensors/+]
",
            "\
version: 1
name: mqtt-literal-pw
blocks:
  src:
    use: std/ingest.mqtt
    with:
      connection: { url: mqtt://127.0.0.1:1883, client_id: c1, password: secret }
      topics: [sensors/+]
      max_messages: 5
",
            "\
version: 1
name: mqtt-unknown-key
blocks:
  src:
    use: std/ingest.mqtt
    with:
      connection: { url: mqtt://127.0.0.1:1883, client_id: c1 }
      topics: [sensors/+]
      max_messages: 5
      bogus: true
",
        ] {
            let pipeline = PipelineConfig::from_yaml_str(yaml, "mallops.yaml", &|_| None).unwrap();
            let Error::Validation(errs) = pipeline.validate(&registry).unwrap_err() else {
                panic!("expected Error::Validation");
            };
            assert!(
                errs.iter().any(|e| e.path.starts_with("blocks.src.with")),
                "expected blocks.src.with path in {errs:?}"
            );
        }
    }

    #[tokio::test]
    async fn ingest_mqtt_cache_policy_is_uncacheable() {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = base_config(1883, "cache-check");
        cfg["max_messages"] = json!(1);
        let (ctx, _cancel) = make_ctx(dir.path().to_path_buf(), cfg);
        let policy = IngestMqtt::new().cache_policy(&ctx).await.unwrap();
        assert_eq!(policy, CachePolicy::Uncacheable);
    }

    #[tokio::test]
    async fn ingest_mqtt_stops_on_max_messages_and_writes_raw_dataset() {
        let port = test_broker::start();
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = base_config(port, "bound-max-msg");
        cfg["max_messages"] = json!(2);
        cfg["max_duration_secs"] = json!(10);
        let (ctx, _cancel) = make_ctx(dir.path().to_path_buf(), cfg);

        let pub_task = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(150)).await;
            publish_qos1(
                port,
                "pub-max-msg",
                vec![
                    ("sensors/a", b"hello-1".to_vec()),
                    ("sensors/b", b"hello-2".to_vec()),
                    ("sensors/c", b"hello-3".to_vec()),
                ],
            )
            .await;
        });

        let block = IngestMqtt::new();
        let outcome = block.run(&ctx, Inputs::new()).await.unwrap();
        pub_task.await.unwrap();

        let BlockOutcome::Produced(drafts) = outcome else {
            panic!("expected Produced");
        };
        let DraftPayload::File(path) = &drafts.get(OUTPUT).unwrap().payload else {
            panic!("expected File payload");
        };
        let (schema, batch) = read_parquet(path);
        assert_eq!(
            schema
                .fields()
                .iter()
                .map(|f| (f.name().as_str(), f.data_type().clone()))
                .collect::<Vec<_>>(),
            vec![
                ("topic", DataType::Utf8),
                (
                    "timestamp",
                    DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into()))
                ),
                ("qos", DataType::Int64),
                ("payload", DataType::Utf8),
            ]
        );
        assert_eq!(batch.num_rows(), 2);
        assert_eq!(
            batch
                .column_by_name("topic")
                .unwrap()
                .as_string::<i32>()
                .iter()
                .collect::<Vec<_>>(),
            vec![Some("sensors/a"), Some("sensors/b")]
        );
        assert_eq!(
            batch
                .column_by_name("qos")
                .unwrap()
                .as_primitive::<Int64Type>()
                .iter()
                .collect::<Vec<_>>(),
            vec![Some(1), Some(1)]
        );
        assert_eq!(
            batch
                .column_by_name("payload")
                .unwrap()
                .as_string::<i32>()
                .iter()
                .collect::<Vec<_>>(),
            vec![Some("hello-1"), Some("hello-2")]
        );
        assert!(
            batch
                .column_by_name("timestamp")
                .unwrap()
                .as_primitive::<TimestampMillisecondType>()
                .iter()
                .all(|ts| ts.is_some_and(|v| v > 1_700_000_000_000))
        );
    }

    #[tokio::test]
    async fn ingest_mqtt_stops_on_max_duration_secs() {
        let port = test_broker::start();
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = base_config(port, "bound-duration");
        cfg["max_duration_secs"] = json!(1);
        cfg["idle_timeout_secs"] = json!(10);
        let (ctx, _cancel) = make_ctx(dir.path().to_path_buf(), cfg);

        // Trickle messages faster than idle_timeout_secs so max_duration_secs fires first.
        let pub_task = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(150)).await;
            publish_qos1(port, "pub-dur-1", vec![("sensors/d", b"tick-1".to_vec())]).await;
            tokio::time::sleep(Duration::from_millis(400)).await;
            publish_qos1(port, "pub-dur-2", vec![("sensors/d", b"tick-2".to_vec())]).await;
        });

        let started = Instant::now();
        IngestMqtt::new().run(&ctx, Inputs::new()).await.unwrap();
        let elapsed = started.elapsed();
        pub_task.await.unwrap();

        assert!(
            elapsed >= Duration::from_millis(900) && elapsed < Duration::from_secs(5),
            "unexpected elapsed: {elapsed:?}"
        );
        let (_, batch) = read_parquet(&dir.path().join(DATA_FILE));
        assert!(batch.num_rows() >= 1, "expected at least 1 message");
    }

    #[tokio::test]
    async fn ingest_mqtt_stops_on_idle_timeout_secs_including_zero_messages() {
        let port = test_broker::start();

        // Zero messages -> valid empty dataset with expected schema.
        let dir_empty = tempfile::tempdir().unwrap();
        let mut cfg_empty = base_config(port, "bound-idle-empty");
        cfg_empty["idle_timeout_secs"] = json!(1);
        cfg_empty["max_duration_secs"] = json!(10);
        let (ctx_empty, _c1) = make_ctx(dir_empty.path().to_path_buf(), cfg_empty);

        let started = Instant::now();
        IngestMqtt::new()
            .run(&ctx_empty, Inputs::new())
            .await
            .unwrap();
        let elapsed = started.elapsed();
        assert!(
            elapsed >= Duration::from_millis(900) && elapsed < Duration::from_secs(5),
            "unexpected idle elapsed: {elapsed:?}"
        );

        let (schema, batch) = read_parquet(&dir_empty.path().join(DATA_FILE));
        assert_eq!(batch.num_rows(), 0);
        assert_eq!(
            schema
                .fields()
                .iter()
                .map(|f| f.name().as_str())
                .collect::<Vec<_>>(),
            vec!["topic", "timestamp", "qos", "payload"]
        );

        // One message resets idle_timeout_secs, then stops after 1s of silence.
        let dir_one = tempfile::tempdir().unwrap();
        let mut cfg_one = base_config(port, "bound-idle-one");
        cfg_one["idle_timeout_secs"] = json!(1);
        cfg_one["max_duration_secs"] = json!(10);
        let (ctx_one, _c2) = make_ctx(dir_one.path().to_path_buf(), cfg_one);

        let pub_task = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(300)).await;
            publish_qos1(port, "pub-idle-1", vec![("sensors/x", b"ping".to_vec())]).await;
        });

        IngestMqtt::new()
            .run(&ctx_one, Inputs::new())
            .await
            .unwrap();
        pub_task.await.unwrap();

        let (_, batch_one) = read_parquet(&dir_one.path().join(DATA_FILE));
        assert_eq!(batch_one.num_rows(), 1);
    }

    #[tokio::test]
    async fn ingest_mqtt_persistent_session_reads_offline_messages_and_acks_them() {
        let port = test_broker::start();
        let block = IngestMqtt::new();

        // Run 1: establish the persistent session subscription and finish on idle timeout (0 rows).
        let dir1 = tempfile::tempdir().unwrap();
        let mut cfg1 = base_config(port, "persist-ingest-client");
        cfg1["idle_timeout_secs"] = json!(1);
        let (ctx1, _c1) = make_ctx(dir1.path().to_path_buf(), cfg1);
        block.run(&ctx1, Inputs::new()).await.unwrap();

        tokio::time::sleep(Duration::from_millis(100)).await;

        // Publish while no run is active.
        publish_qos1(
            port,
            "offline-pub",
            vec![
                ("sensors/1", b"offline-a".to_vec()),
                ("sensors/2", b"offline-b".to_vec()),
            ],
        )
        .await;

        // Run 2: same client_id reads both offline messages and acks them after writing parquet.
        let dir2 = tempfile::tempdir().unwrap();
        let mut cfg2 = base_config(port, "persist-ingest-client");
        cfg2["max_messages"] = json!(2);
        cfg2["idle_timeout_secs"] = json!(5);
        let (ctx2, _c2) = make_ctx(dir2.path().to_path_buf(), cfg2);
        block.run(&ctx2, Inputs::new()).await.unwrap();

        let (_, batch2) = read_parquet(&dir2.path().join(DATA_FILE));
        assert_eq!(
            batch2
                .column_by_name("payload")
                .unwrap()
                .as_string::<i32>()
                .iter()
                .collect::<Vec<_>>(),
            vec![Some("offline-a"), Some("offline-b")]
        );

        tokio::time::sleep(Duration::from_millis(100)).await;

        // Run 3: acked messages must NOT be redelivered.
        let dir3 = tempfile::tempdir().unwrap();
        let mut cfg3 = base_config(port, "persist-ingest-client");
        cfg3["idle_timeout_secs"] = json!(1);
        let (ctx3, _c3) = make_ctx(dir3.path().to_path_buf(), cfg3);
        block.run(&ctx3, Inputs::new()).await.unwrap();

        let (schema3, batch3) = read_parquet(&dir3.path().join(DATA_FILE));
        assert_eq!(batch3.num_rows(), 0);
        assert_eq!(
            schema3
                .fields()
                .iter()
                .map(|f| f.name().as_str())
                .collect::<Vec<_>>(),
            vec!["topic", "timestamp", "qos", "payload"]
        );
    }

    #[tokio::test]
    async fn ingest_mqtt_cancelled_run_redelivers_messages_on_next_run() {
        let port = test_broker::start();
        let block = IngestMqtt::new();

        // Run 1: expects 2 messages, receives 1, then gets cancelled before returning.
        let dir1 = tempfile::tempdir().unwrap();
        let mut cfg1 = base_config(port, "cancel-redeliver-client");
        cfg1["max_messages"] = json!(2);
        cfg1["max_duration_secs"] = json!(10);
        let (ctx1, cancel1) = make_ctx(dir1.path().to_path_buf(), cfg1);

        let trigger = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(150)).await;
            publish_qos1(
                port,
                "cancel-pub",
                vec![("sensors/c", b"must-survive-cancel".to_vec())],
            )
            .await;
            tokio::time::sleep(Duration::from_millis(200)).await;
            cancel1.cancel();
        });

        let started = Instant::now();
        let err = block.run(&ctx1, Inputs::new()).await.unwrap_err();
        let elapsed = started.elapsed();
        trigger.await.unwrap();
        assert!(matches!(err, Error::Cancelled), "expected Cancelled: {err}");
        assert!(
            elapsed < Duration::from_secs(3),
            "cancellation should stop reading promptly, took {elapsed:?}"
        );
        assert!(!dir1.path().join(DATA_FILE).exists());

        tokio::time::sleep(Duration::from_millis(100)).await;

        // Run 2: same client_id receives the redelivered message.
        let dir2 = tempfile::tempdir().unwrap();
        let mut cfg2 = base_config(port, "cancel-redeliver-client");
        cfg2["max_messages"] = json!(1);
        cfg2["idle_timeout_secs"] = json!(5);
        let (ctx2, _c2) = make_ctx(dir2.path().to_path_buf(), cfg2);
        block.run(&ctx2, Inputs::new()).await.unwrap();

        let (_, batch) = read_parquet(&dir2.path().join(DATA_FILE));
        assert_eq!(
            batch
                .column_by_name("payload")
                .unwrap()
                .as_string::<i32>()
                .iter()
                .collect::<Vec<_>>(),
            vec![Some("must-survive-cancel")]
        );
    }

    #[tokio::test]
    async fn ingest_mqtt_schema_typing_missing_null_and_extra_fields() {
        let port = test_broker::start();
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = base_config(port, "schema-typed-client");
        cfg["max_messages"] = json!(2);
        cfg["idle_timeout_secs"] = json!(5);
        cfg["schema"] = json!([
            { "name": "ok", "type": "bool" },
            { "name": "count", "type": "int64" },
            { "name": "temp", "type": "float64" },
            { "name": "label", "type": "string" },
            { "name": "day", "type": "date32" },
            { "name": "ts", "type": "timestamp" },
        ]);
        let (ctx, _cancel) = make_ctx(dir.path().to_path_buf(), cfg);

        let pub_task = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(150)).await;
            publish_qos1(
                port,
                "schema-pub",
                vec![
                    (
                        "sensors/s1",
                        br#"{"ok":true,"count":7,"temp":21.5,"label":"warm","day":"2026-01-15","ts":"2024-01-01T00:00:00Z","extra":"ignored"}"#
                            .to_vec(),
                    ),
                    (
                        "sensors/s2",
                        br#"{"ok":false,"temp":20,"label":null}"#.to_vec(),
                    ),
                ],
            )
            .await;
        });

        IngestMqtt::new().run(&ctx, Inputs::new()).await.unwrap();
        pub_task.await.unwrap();

        let (schema, batch) = read_parquet(&dir.path().join(DATA_FILE));
        assert_eq!(
            schema
                .fields()
                .iter()
                .map(|f| f.name().as_str())
                .collect::<Vec<_>>(),
            vec![
                "topic",
                "timestamp",
                "qos",
                "ok",
                "count",
                "temp",
                "label",
                "day",
                "ts",
            ]
        );
        assert_eq!(batch.num_rows(), 2);
        assert_eq!(
            batch
                .column_by_name("ok")
                .unwrap()
                .as_boolean()
                .iter()
                .collect::<Vec<_>>(),
            vec![Some(true), Some(false)]
        );
        assert_eq!(
            batch
                .column_by_name("count")
                .unwrap()
                .as_primitive::<Int64Type>()
                .iter()
                .collect::<Vec<_>>(),
            vec![Some(7), None]
        );
        assert_eq!(
            batch
                .column_by_name("temp")
                .unwrap()
                .as_primitive::<Float64Type>()
                .iter()
                .collect::<Vec<_>>(),
            vec![Some(21.5), Some(20.0)]
        );
        assert_eq!(
            batch
                .column_by_name("label")
                .unwrap()
                .as_string::<i32>()
                .iter()
                .collect::<Vec<_>>(),
            vec![Some("warm"), None]
        );
        // 2026-01-15 is 20468 days since 1970-01-01.
        assert_eq!(
            batch
                .column_by_name("day")
                .unwrap()
                .as_primitive::<Date32Type>()
                .iter()
                .collect::<Vec<_>>(),
            vec![Some(20468), None]
        );
        assert_eq!(
            batch
                .column_by_name("ts")
                .unwrap()
                .as_primitive::<TimestampMillisecondType>()
                .iter()
                .collect::<Vec<_>>(),
            vec![Some(1_704_067_200_000), None]
        );
    }

    #[tokio::test]
    async fn ingest_mqtt_on_invalid_fail_redelivers_and_skip_acks_and_warns_count_only() {
        let port = test_broker::start();
        let block = IngestMqtt::new();
        let schema = json!([{ "name": "v", "type": "int64" }]);

        // Run 1: on_invalid = fail (default) fails on wrong type and does NOT ack messages.
        let dir1 = tempfile::tempdir().unwrap();
        let mut cfg_fail = base_config(port, "invalid-client");
        cfg_fail["max_messages"] = json!(3);
        cfg_fail["idle_timeout_secs"] = json!(5);
        cfg_fail["schema"] = schema.clone();
        let (ctx1, _c1) = make_ctx(dir1.path().to_path_buf(), cfg_fail);

        let secret_payload_marker = "DO_NOT_LOG_THIS_PAYLOAD_9999";
        let bad_payload = format!(r#"{{"v":"{secret_payload_marker}"}}"#).into_bytes();
        let pub_task = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(150)).await;
            publish_qos1(
                port,
                "invalid-pub",
                vec![
                    ("sensors/1", br#"{"v":1}"#.to_vec()),
                    ("sensors/2", bad_payload),
                    ("sensors/3", br#"{"v":3}"#.to_vec()),
                ],
            )
            .await;
        });

        let err = block.run(&ctx1, Inputs::new()).await.unwrap_err();
        pub_task.await.unwrap();
        let err_msg = err.to_string();
        assert!(matches!(err, Error::Runtime(_)), "{err_msg}");
        assert!(
            !err_msg.contains(secret_payload_marker),
            "payload leaked into error: {err_msg}"
        );

        tokio::time::sleep(Duration::from_millis(100)).await;

        // Run 2: same client_id with on_invalid = skip receives all 3 redelivered messages,
        // keeps the 2 valid ones, skips and acks the invalid one, and emits one warning without payloads.
        let dir2 = tempfile::tempdir().unwrap();
        let mut cfg_skip = base_config(port, "invalid-client");
        cfg_skip["max_messages"] = json!(3);
        cfg_skip["idle_timeout_secs"] = json!(5);
        cfg_skip["schema"] = schema.clone();
        cfg_skip["on_invalid"] = json!("skip");
        let (ctx2, _c2) = make_ctx(dir2.path().to_path_buf(), cfg_skip);

        // Capture tracing output on this subscriber.
        let logs: Arc<Mutex<Vec<u8>>> = Arc::new(Mutex::new(Vec::new()));
        let logs_writer = Arc::clone(&logs);
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_writer(move || SharedBuf(Arc::clone(&logs_writer)))
            .finish();
        let _guard = tracing::subscriber::set_default(subscriber);

        block.run(&ctx2, Inputs::new()).await.unwrap();
        drop(_guard);

        let log_text = String::from_utf8(logs.lock().unwrap().clone()).unwrap();
        assert!(
            log_text.contains("skipped=1"),
            "expected skipped=1 warn: {log_text}"
        );
        assert!(
            !log_text.contains(secret_payload_marker),
            "payload leaked into warning log: {log_text}"
        );

        let (_, batch2) = read_parquet(&dir2.path().join(DATA_FILE));
        assert_eq!(
            batch2
                .column_by_name("v")
                .unwrap()
                .as_primitive::<Int64Type>()
                .iter()
                .collect::<Vec<_>>(),
            vec![Some(1), Some(3)]
        );

        tokio::time::sleep(Duration::from_millis(100)).await;

        // Run 3: skipped message was acked, so nothing is redelivered.
        let dir3 = tempfile::tempdir().unwrap();
        let mut cfg3 = base_config(port, "invalid-client");
        cfg3["idle_timeout_secs"] = json!(1);
        cfg3["schema"] = schema;
        let (ctx3, _c3) = make_ctx(dir3.path().to_path_buf(), cfg3);
        block.run(&ctx3, Inputs::new()).await.unwrap();

        let (schema3, batch3) = read_parquet(&dir3.path().join(DATA_FILE));
        assert_eq!(batch3.num_rows(), 0);
        assert_eq!(
            schema3
                .fields()
                .iter()
                .map(|f| f.name().as_str())
                .collect::<Vec<_>>(),
            vec!["topic", "timestamp", "qos", "v"]
        );
    }

    #[tokio::test]
    async fn ingest_mqtt_enforces_max_payload_bytes_and_utf8_raw_payloads() {
        let port = test_broker::start();
        let block = IngestMqtt::new();

        // Oversized payload fails with on_invalid = fail.
        let dir_fail = tempfile::tempdir().unwrap();
        let mut cfg_fail = base_config(port, "limit-fail-client");
        cfg_fail["max_messages"] = json!(1);
        cfg_fail["idle_timeout_secs"] = json!(5);
        cfg_fail["max_payload_bytes"] = json!(5);
        let (ctx_fail, _c1) = make_ctx(dir_fail.path().to_path_buf(), cfg_fail);

        let pub1 = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(150)).await;
            publish_qos1(
                port,
                "limit-pub-1",
                vec![("sensors/big", b"123456".to_vec())],
            )
            .await;
        });

        let err = block.run(&ctx_fail, Inputs::new()).await.unwrap_err();
        pub1.await.unwrap();
        assert!(
            matches!(err, Error::Runtime(ref m) if m.contains("max_payload_bytes")),
            "{err}"
        );

        // Oversized + non-UTF-8 payloads are skipped with on_invalid = skip; valid one kept.
        let dir_skip = tempfile::tempdir().unwrap();
        let mut cfg_skip = base_config(port, "limit-skip-client");
        cfg_skip["max_messages"] = json!(3);
        cfg_skip["idle_timeout_secs"] = json!(5);
        cfg_skip["max_payload_bytes"] = json!(5);
        cfg_skip["on_invalid"] = json!("skip");
        let (ctx_skip, _c2) = make_ctx(dir_skip.path().to_path_buf(), cfg_skip);

        let pub2 = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(150)).await;
            publish_qos1(
                port,
                "limit-pub-2",
                vec![
                    ("sensors/1", b"123456".to_vec()),     // > 5 bytes
                    ("sensors/2", vec![0xff, 0xfe, 0xfd]), // invalid UTF-8
                    ("sensors/3", b"12345".to_vec()),      // exactly 5 bytes, valid
                ],
            )
            .await;
        });

        block.run(&ctx_skip, Inputs::new()).await.unwrap();
        pub2.await.unwrap();

        let (_, batch) = read_parquet(&dir_skip.path().join(DATA_FILE));
        assert_eq!(
            batch
                .column_by_name("payload")
                .unwrap()
                .as_string::<i32>()
                .iter()
                .collect::<Vec<_>>(),
            vec![Some("12345")]
        );
    }

    #[tokio::test]
    async fn ingest_mqtt_closes_batch_on_inflight_stall_and_next_run_reads_rest() {
        let port = test_broker::start();
        let block = IngestMqtt::with_stall_timeout(Duration::from_millis(300));

        // 0 messages received: must keep waiting past stall_timeout until a message arrives.
        let dir0 = tempfile::tempdir().unwrap();
        let mut cfg0 = base_config(port, "inflight-zero-wait");
        cfg0["max_messages"] = json!(1);
        let (ctx0, _c0) = make_ctx(dir0.path().to_path_buf(), cfg0);
        let pub0 = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(500)).await;
            publish_qos1(port, "zero-wait-pub", vec![("sensors/z", b"late".to_vec())]).await;
        });
        block.run(&ctx0, Inputs::new()).await.unwrap();
        pub0.await.unwrap();
        let (_, batch0) = read_parquet(&dir0.path().join(DATA_FILE));
        assert_eq!(batch0.num_rows(), 1);

        // Establish persistent session before queuing >100 messages (rumqttd window is 100).
        let dir_init = tempfile::tempdir().unwrap();
        let mut cfg_init = base_config(port, "inflight-stall-client");
        cfg_init["idle_timeout_secs"] = json!(1);
        let (ctx_init, _ci) = make_ctx(dir_init.path().to_path_buf(), cfg_init);
        block.run(&ctx_init, Inputs::new()).await.unwrap();

        tokio::time::sleep(Duration::from_millis(100)).await;

        let total = 150usize;
        let msgs: Vec<(&str, Vec<u8>)> = (0..total)
            .map(|i| ("sensors/s", format!("msg-{i:03}").into_bytes()))
            .collect();
        publish_qos1(port, "inflight-pub", msgs).await;

        // Run 1: only max_messages (no duration/idle). Hits broker in-flight window (100),
        // closes after stall_timeout with a warn, and acks those 100.
        let dir1 = tempfile::tempdir().unwrap();
        let mut cfg1 = base_config(port, "inflight-stall-client");
        cfg1["max_messages"] = json!(total);
        let (ctx1, _c1) = make_ctx(dir1.path().to_path_buf(), cfg1);

        let logs: Arc<Mutex<Vec<u8>>> = Arc::new(Mutex::new(Vec::new()));
        let logs_writer = Arc::clone(&logs);
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_writer(move || SharedBuf(Arc::clone(&logs_writer)))
            .finish();
        let _guard = tracing::subscriber::set_default(subscriber);

        block.run(&ctx1, Inputs::new()).await.unwrap();
        drop(_guard);

        let log_text = String::from_utf8(logs.lock().unwrap().clone()).unwrap();
        assert!(
            log_text.contains("in-flight window") && log_text.contains("received=100"),
            "expected in-flight window stall warning with counts: {log_text}"
        );
        assert!(
            !log_text.contains("msg-"),
            "payload leaked into stall warning: {log_text}"
        );

        let (_, batch1) = read_parquet(&dir1.path().join(DATA_FILE));
        assert_eq!(batch1.num_rows(), 100);

        tokio::time::sleep(Duration::from_millis(100)).await;

        // Run 2: reads the remaining 50 messages; combined set has all 150 with no duplicates.
        let dir2 = tempfile::tempdir().unwrap();
        let mut cfg2 = base_config(port, "inflight-stall-client");
        cfg2["max_messages"] = json!(total);
        let (ctx2, _c2) = make_ctx(dir2.path().to_path_buf(), cfg2);
        block.run(&ctx2, Inputs::new()).await.unwrap();

        let (_, batch2) = read_parquet(&dir2.path().join(DATA_FILE));
        assert_eq!(batch2.num_rows(), 50);

        let mut got: Vec<String> = batch1
            .column_by_name("payload")
            .unwrap()
            .as_string::<i32>()
            .iter()
            .chain(
                batch2
                    .column_by_name("payload")
                    .unwrap()
                    .as_string::<i32>()
                    .iter(),
            )
            .map(|s| s.unwrap().to_owned())
            .collect();
        let unique: HashSet<&str> = got.iter().map(String::as_str).collect();
        assert_eq!(got.len(), total);
        assert_eq!(unique.len(), total, "unexpected duplicates across runs");
        got.sort();
        let expected: Vec<String> = (0..total).map(|i| format!("msg-{i:03}")).collect();
        assert_eq!(got, expected);
    }

    #[tokio::test]
    async fn ingest_mqtt_puback_flush_failure_returns_ok_with_all_rows() {
        use std::io::{Read, Write};
        use std::net::TcpListener;

        fn read_pkt(socket: &mut std::net::TcpStream) -> (u8, Vec<u8>) {
            let mut hdr = [0u8; 2];
            socket.read_exact(&mut hdr).unwrap();
            let pkt_type = hdr[0] >> 4;
            let len = usize::from(hdr[1]);
            let mut body = vec![0u8; len];
            socket.read_exact(&mut body).unwrap();
            (pkt_type, body)
        }

        let total = 80usize;
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = std::thread::spawn(move || {
            let (mut socket, _) = listener.accept().unwrap();
            let (pkt_type, _) = read_pkt(&mut socket);
            assert_eq!(pkt_type, 1, "expected CONNECT");
            // CONNACK(Success)
            socket.write_all(&[0x20, 0x03, 0x00, 0x00, 0x00]).unwrap();

            let (pkt_type, sub_body) = read_pkt(&mut socket);
            assert_eq!(pkt_type, 8, "expected SUBSCRIBE");
            // SUBACK(QoS 1 granted = 0x01)
            socket
                .write_all(&[0x90, 0x04, sub_body[0], sub_body[1], 0x00, 0x01])
                .unwrap();

            // Send `total` QoS 1 PUBLISH packets on topic "sensors/x".
            let topic = b"sensors/x";
            for idx in 0..total {
                let pkid = (idx as u16) + 1;
                let payload = format!("row-{idx:02}");
                let mut body = Vec::new();
                body.extend_from_slice(&(topic.len() as u16).to_be_bytes());
                body.extend_from_slice(topic);
                body.extend_from_slice(&pkid.to_be_bytes());
                body.push(0x00); // properties length
                body.extend_from_slice(payload.as_bytes());
                let mut pkt = vec![0x32, body.len() as u8];
                pkt.extend_from_slice(&body);
                socket.write_all(&pkt).unwrap();
            }
            socket.flush().unwrap();

            // Wait for the first PUBACK, then send DISCONNECT(0x8B) and close abruptly.
            let (pkt_type, _) = read_pkt(&mut socket);
            assert_eq!(pkt_type, 4, "expected PUBACK");
            let _ = socket.write_all(&[0xE0, 0x02, 0x8B, 0x00]);
            let _ = socket.flush();
            drop(socket);
        });

        let dir = tempfile::tempdir().unwrap();
        let mut cfg = base_config(port, "flush-fail-client");
        cfg["max_messages"] = json!(total);
        let (ctx, _c) = make_ctx(dir.path().to_path_buf(), cfg);

        let logs: Arc<Mutex<Vec<u8>>> = Arc::new(Mutex::new(Vec::new()));
        let logs_writer = Arc::clone(&logs);
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_writer(move || SharedBuf(Arc::clone(&logs_writer)))
            .finish();
        let _guard = tracing::subscriber::set_default(subscriber);

        let outcome = IngestMqtt::new().run(&ctx, Inputs::new()).await.unwrap();
        drop(_guard);
        server.join().unwrap();

        assert!(matches!(outcome, BlockOutcome::Produced(_)));
        let (_, batch) = read_parquet(&dir.path().join(DATA_FILE));
        assert_eq!(batch.num_rows(), total);
        let got: Vec<&str> = batch
            .column_by_name("payload")
            .unwrap()
            .as_string::<i32>()
            .iter()
            .map(Option::unwrap)
            .collect();
        let expected: Vec<String> = (0..total).map(|i| format!("row-{i:02}")).collect();
        let expected_refs: Vec<&str> = expected.iter().map(String::as_str).collect();
        assert_eq!(got, expected_refs);
        let log_text = String::from_utf8(logs.lock().unwrap().clone()).unwrap();
        assert!(
            log_text.contains("PUBACK"),
            "expected PUBACK flush warning: {log_text}"
        );
    }

    #[test]
    fn ingest_mqtt_topic_matches_filter_rules() {
        assert!(topic_matches_filter("sensors/a", "sensors/+"));
        assert!(!topic_matches_filter("sensors/a/b", "sensors/+"));
        assert!(topic_matches_filter("sensors/a", "sensors/a/#"));
        assert!(topic_matches_filter("sensors/a/b/c", "sensors/a/#"));
        assert!(!topic_matches_filter("sensors", "sensors/a/#"));
        assert!(topic_matches_filter("/finance", "+/+"));
        assert!(topic_matches_filter("/finance", "/+"));
        assert!(!topic_matches_filter("/finance", "+"));
        assert!(!topic_matches_filter("$SYS/load", "#"));
        assert!(!topic_matches_filter("$SYS/load", "+/load"));
        assert!(topic_matches_filter("$SYS/load", "$SYS/#"));
        assert!(topic_matches_filter("sensors/a", "$share/group1/sensors/+"));
        assert!(topic_matches_filter(
            "sensors/a/b",
            "$share/workers/sensors/#"
        ));
        assert!(!topic_matches_filter("other/a", "$share/group1/sensors/+"));
    }

    #[tokio::test]
    async fn ingest_mqtt_drops_and_acks_unmatched_topics_after_topic_change() {
        let port = test_broker::start();
        let block = IngestMqtt::new();

        // Run 1: establish persistent session on old/+.
        let dir1 = tempfile::tempdir().unwrap();
        let mut cfg1 = base_config(port, "topic-change-client");
        cfg1["topics"] = json!(["old/+"]);
        cfg1["idle_timeout_secs"] = json!(1);
        let (ctx1, _c1) = make_ctx(dir1.path().to_path_buf(), cfg1);
        block.run(&ctx1, Inputs::new()).await.unwrap();

        tokio::time::sleep(Duration::from_millis(100)).await;

        // Publish stale messages to old/+ while offline.
        publish_qos1(
            port,
            "topic-change-pub-old",
            vec![
                ("old/1", b"stale-1".to_vec()),
                ("old/2", b"stale-2".to_vec()),
            ],
        )
        .await;

        // Run 2: same client_id, changed topics to new/+, max_messages = 1.
        // Stale old/* messages must be dropped & acked without counting toward max_messages.
        let dir2 = tempfile::tempdir().unwrap();
        let mut cfg2 = base_config(port, "topic-change-client");
        cfg2["topics"] = json!(["new/+"]);
        cfg2["max_messages"] = json!(1);
        cfg2["idle_timeout_secs"] = json!(3);
        let (ctx2, _c2) = make_ctx(dir2.path().to_path_buf(), cfg2);

        let pub_new = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(200)).await;
            publish_qos1(
                port,
                "topic-change-pub-new",
                vec![("new/1", b"fresh-1".to_vec())],
            )
            .await;
        });

        let logs: Arc<Mutex<Vec<u8>>> = Arc::new(Mutex::new(Vec::new()));
        let logs_writer = Arc::clone(&logs);
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_writer(move || SharedBuf(Arc::clone(&logs_writer)))
            .finish();
        let _guard = tracing::subscriber::set_default(subscriber);

        block.run(&ctx2, Inputs::new()).await.unwrap();
        drop(_guard);
        pub_new.await.unwrap();

        let log_text = String::from_utf8(logs.lock().unwrap().clone()).unwrap();
        assert!(
            log_text.contains("unmatched=2"),
            "expected unmatched=2 warn: {log_text}"
        );
        assert!(
            !log_text.contains("stale-") && !log_text.contains("old/"),
            "topic or payload leaked into unmatched warning: {log_text}"
        );

        let (_, batch2) = read_parquet(&dir2.path().join(DATA_FILE));
        assert_eq!(
            batch2
                .column_by_name("topic")
                .unwrap()
                .as_string::<i32>()
                .iter()
                .collect::<Vec<_>>(),
            vec![Some("new/1")]
        );
        assert_eq!(
            batch2
                .column_by_name("payload")
                .unwrap()
                .as_string::<i32>()
                .iter()
                .collect::<Vec<_>>(),
            vec![Some("fresh-1")]
        );

        tokio::time::sleep(Duration::from_millis(100)).await;

        // Run 3: stale messages were acked, so nothing is redelivered.
        let dir3 = tempfile::tempdir().unwrap();
        let mut cfg3 = base_config(port, "topic-change-client");
        cfg3["topics"] = json!(["new/+"]);
        cfg3["idle_timeout_secs"] = json!(1);
        let (ctx3, _c3) = make_ctx(dir3.path().to_path_buf(), cfg3);
        block.run(&ctx3, Inputs::new()).await.unwrap();

        let (_, batch3) = read_parquet(&dir3.path().join(DATA_FILE));
        assert_eq!(batch3.num_rows(), 0);
    }

    #[tokio::test]
    async fn ingest_mqtt_parquet_write_failure_redelivers_messages() {
        let port = test_broker::start();
        let block = IngestMqtt::new();

        // Run 1: pre-create a directory at data.parquet so writing the draft fails.
        let dir1 = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir1.path().join(DATA_FILE)).unwrap();
        let mut cfg1 = base_config(port, "write-fail-client");
        cfg1["max_messages"] = json!(1);
        cfg1["idle_timeout_secs"] = json!(5);
        let (ctx1, _c1) = make_ctx(dir1.path().to_path_buf(), cfg1);

        let pub_task = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(150)).await;
            publish_qos1(
                port,
                "write-fail-pub",
                vec![("sensors/w", b"must-redeliver-after-write-fail".to_vec())],
            )
            .await;
        });

        let err = block.run(&ctx1, Inputs::new()).await.unwrap_err();
        pub_task.await.unwrap();
        assert!(matches!(err, Error::Runtime(_)), "{err}");

        tokio::time::sleep(Duration::from_millis(100)).await;

        // Run 2: same client_id receives the redelivered message because Run 1 did not ack.
        let dir2 = tempfile::tempdir().unwrap();
        let mut cfg2 = base_config(port, "write-fail-client");
        cfg2["max_messages"] = json!(1);
        cfg2["idle_timeout_secs"] = json!(5);
        let (ctx2, _c2) = make_ctx(dir2.path().to_path_buf(), cfg2);
        block.run(&ctx2, Inputs::new()).await.unwrap();

        let (_, batch) = read_parquet(&dir2.path().join(DATA_FILE));
        assert_eq!(
            batch
                .column_by_name("payload")
                .unwrap()
                .as_string::<i32>()
                .iter()
                .collect::<Vec<_>>(),
            vec![Some("must-redeliver-after-write-fail")]
        );
    }

    struct SharedBuf(Arc<Mutex<Vec<u8>>>);

    impl std::io::Write for SharedBuf {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
}
