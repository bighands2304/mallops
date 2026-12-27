//! MQTT 5 front end of [`Server`](super::Server): subscribes to a request topic filter, runs
//! inference through [`answer`], and publishes predictions, errors, and optional drift events
//! (ADR-0009 D3, #37).
//!
//! One dedicated task owns [`EventLoop`] and only calls [`EventLoop::poll`] in a loop (never in a
//! `select!`, never dropped mid-write). The dispatcher never awaits the client channels or a
//! concurrency permit; each request runs in its own task, awaits its permit outside the request
//! timeout, and reports completion so incoming `QoS 1` `PUBACK`s are sent strictly in arrival
//! order (MQTT-4.6.0-2) and only for the current connection generation.

use std::collections::VecDeque;
use std::future::Future;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, Instant};

use axum::http::StatusCode;
use mallops_core::config::MqttConfig;
use mallops_core::{CancelSource, CancelToken, Error, SecretProvider};
use rumqttc::mqttbytes::QoS;
use rumqttc::mqttbytes::v5::{
    Packet, PubAckReason, Publish, PublishProperties, RetainForwardRule, SubscribeReasonCode,
};
use rumqttc::{
    AckMode, AsyncClient, ClientError, Event, EventLoop, ManualAck, MqttOptions, Outgoing,
    PublishNoticeError, PublishOptions, SubscribeFilterInput, ValidatedTopicFilter,
};
use serde_json::json;
use tokio::sync::{mpsc, oneshot};
use tokio::time::Instant as TokioInstant;

use super::{Guard, ServeHandle, answer};
use crate::mqtt::{ConnectionExt as _, SubscriberSessionStore, topic_matches_filter};

const INITIAL_RECONNECT_DELAY: Duration = Duration::from_millis(250);
const MAX_RECONNECT_DELAY: Duration = Duration::from_secs(30);
const MAX_CONSECUTIVE_DROPS: usize = 5;
const DISCONNECT_FLUSH_TIMEOUT: Duration = Duration::from_secs(5);
const PACKET_HEADER_HEADROOM: u64 = 64 * 1024;
const MIN_MAX_QUEUED: usize = 128;
pub(super) const DRIFT_CHANNEL_CAPACITY: usize = 256;

/// Test-only event hook for deterministic synchronization without sleeps.
#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum TestHookEvent {
    ConnAck,
    SubAck,
    PubAckFlushed(u16),
    IgnoredOnShutdown,
}

/// Delay bounds lowered by tests to avoid multi-second waits.
#[derive(Clone)]
pub(super) struct Timing {
    pub(super) initial_backoff: Duration,
    pub(super) max_backoff: Duration,
    pub(super) disconnect_timeout: Duration,
    #[cfg(test)]
    pub(super) hook_tx: Option<mpsc::UnboundedSender<TestHookEvent>>,
}

impl Default for Timing {
    fn default() -> Self {
        Self {
            initial_backoff: INITIAL_RECONNECT_DELAY,
            max_backoff: MAX_RECONNECT_DELAY,
            disconnect_timeout: DISCONNECT_FLUSH_TIMEOUT,
            #[cfg(test)]
            hook_tx: None,
        }
    }
}

/// One piece of a single topic level in a configured template.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Segment {
    Literal(String),
    Level(usize),
}

/// Validated `response_topic` or `error_topic` template supporting `{topic.N}` placeholders.
#[derive(Debug, Clone, PartialEq, Eq)]
struct TopicTemplate {
    levels: Vec<Vec<Segment>>,
}

impl TopicTemplate {
    fn parse(raw: &str, field: &str, guaranteed_levels: usize) -> Result<Self, Error> {
        let bad = |msg: &str| Error::Config(format!("invalid `{field}`: {msg}"));
        if raw.is_empty() {
            return Err(bad("must not be empty"));
        }
        let mut levels = Vec::new();
        let mut has_placeholder = false;
        for part in raw.split('/') {
            let mut segs = Vec::new();
            let mut rest = part;
            while let Some((lit, after_open)) = rest.split_once('{') {
                if !lit.is_empty() {
                    check_literal(lit, field)?;
                    segs.push(Segment::Literal(lit.to_owned()));
                }
                let (inner, tail) = after_open
                    .split_once('}')
                    .ok_or_else(|| bad("unclosed `{`"))?;
                let idx_str = inner.strip_prefix("topic.").ok_or_else(|| {
                    bad("only `{topic.N}` placeholders are supported in MQTT serving topics")
                })?;
                if idx_str.is_empty() || !idx_str.bytes().all(|b| b.is_ascii_digit()) {
                    return Err(bad(
                        "only `{topic.N}` placeholders with a non-negative integer N are supported",
                    ));
                }
                let idx: usize = idx_str
                    .parse()
                    .map_err(|_| bad("topic level index in `{topic.N}` is too large"))?;
                if idx >= guaranteed_levels {
                    return Err(Error::Config(format!(
                        "invalid `{field}`: placeholder `{{topic.{idx}}}` is not guaranteed by `request_topic` (only {guaranteed_levels} level(s) guaranteed)"
                    )));
                }
                has_placeholder = true;
                segs.push(Segment::Level(idx));
                rest = tail;
            }
            if !rest.is_empty() {
                check_literal(rest, field)?;
                segs.push(Segment::Literal(rest.to_owned()));
            }
            levels.push(segs);
        }
        if !has_placeholder && !valid_publish_topic(raw) {
            return Err(bad("not a valid MQTT publish topic"));
        }
        Ok(Self { levels })
    }

    /// Whether a topic rendered from this template could match `real_filter` (treating any level
    /// that contains a `{topic.N}` placeholder as a single-level wildcard).
    fn could_match_filter(&self, real_filter: &str) -> bool {
        let f_levels: Vec<&str> = real_filter.split('/').collect();
        // MQTT-4.7.2-1: a leading '+' or '#' filter never matches a topic starting with '$'.
        if let Some(first) = self.levels.first()
            && !level_has_placeholder(first)
            && level_literal(first).starts_with('$')
            && matches!(f_levels.first(), Some(&"+" | &"#"))
        {
            return false;
        }
        for (i, fl) in f_levels.iter().enumerate() {
            if *fl == "#" {
                return true;
            }
            let Some(tl) = self.levels.get(i) else {
                return false;
            };
            if *fl == "+" || level_has_placeholder(tl) {
                continue;
            }
            if level_literal(tl) != *fl {
                return false;
            }
        }
        self.levels.len() == f_levels.len()
    }

    fn render(&self, req_levels: &[&str]) -> String {
        let mut out = String::new();
        for (i, level) in self.levels.iter().enumerate() {
            if i > 0 {
                out.push('/');
            }
            for seg in level {
                match seg {
                    Segment::Literal(s) => out.push_str(s),
                    Segment::Level(idx) => {
                        if let Some(val) = req_levels.get(*idx) {
                            out.push_str(val);
                        }
                    }
                }
            }
        }
        out
    }
}

fn level_has_placeholder(segs: &[Segment]) -> bool {
    segs.iter().any(|s| matches!(s, Segment::Level(_)))
}

fn level_literal(segs: &[Segment]) -> &str {
    match segs {
        [Segment::Literal(s)] => s.as_str(),
        _ => "",
    }
}

fn valid_publish_topic(topic: &str) -> bool {
    !topic.is_empty() && topic.len() <= usize::from(u16::MAX) && rumqttc::valid_topic(topic)
}

fn check_literal(lit: &str, field: &str) -> Result<(), Error> {
    if lit.contains('}') {
        return Err(Error::Config(format!("invalid `{field}`: unmatched `}}`")));
    }
    if lit.chars().any(|c| matches!(c, '+' | '#' | '\0')) {
        return Err(Error::Config(format!(
            "invalid `{field}`: MQTT publish topics must not contain `+`, `#`, or NUL"
        )));
    }
    Ok(())
}

/// Validates `request_topic` and returns the underlying filter (with any `$share/<group>/` prefix
/// stripped) and the number of topic levels guaranteed to exist in every matching message.
fn parse_request_filter(raw: &str) -> Result<(ValidatedTopicFilter, &str, usize), Error> {
    let real = if let Some(after_share) = raw.strip_prefix("$share/") {
        let (group, filter) = after_share.split_once('/').ok_or_else(|| {
            Error::Config(
                "invalid `request_topic`: shared subscription must have the form `$share/<group>/<filter>`"
                    .into(),
            )
        })?;
        if group.is_empty() || group.contains('+') || group.contains('#') {
            return Err(Error::Config(
                "invalid `request_topic`: shared subscription group must be non-empty and contain no wildcards"
                    .into(),
            ));
        }
        if filter.is_empty() {
            return Err(Error::Config(
                "invalid `request_topic`: shared subscription filter must not be empty".into(),
            ));
        }
        ValidatedTopicFilter::new(filter.to_owned())
            .map_err(|e| Error::Config(format!("invalid `request_topic` filter `{raw}`: {e}")))?;
        filter
    } else {
        raw
    };
    let validated = ValidatedTopicFilter::new(raw.to_owned())
        .map_err(|e| Error::Config(format!("invalid `request_topic` filter `{raw}`: {e}")))?;
    let parts: Vec<&str> = real.split('/').collect();
    let guaranteed = if parts.last() == Some(&"#") {
        parts.len() - 1
    } else {
        parts.len()
    };
    Ok((validated, real, guaranteed))
}

/// Validated MQTT serving settings built once at startup (D6).
pub(super) struct ValidatedConfig {
    request_topic: String,
    request_filter: ValidatedTopicFilter,
    response_topic: Option<TopicTemplate>,
    error_topic: TopicTemplate,
    drift_topic: Option<String>,
    qos: QoS,
}

impl ValidatedConfig {
    pub(super) fn has_drift_topic(&self) -> bool {
        self.drift_topic.is_some()
    }
}

/// Validates `config` (D6) and builds the [`MqttOptions`] (resolving secrets and TLS).
pub(super) fn prepare(
    config: &MqttConfig,
    secrets: &dyn SecretProvider,
    max_concurrency: usize,
    max_body_bytes: usize,
) -> Result<(ValidatedConfig, MqttOptions), Error> {
    if crate::has_secret_ref(config) {
        return Err(Error::Config(
            "`${secret:...}` is not supported in `serve.mqtt`; use `password_secret` / `tls.key_secret` with the secret name"
                .into(),
        ));
    }
    config.connection.validate()?;
    let qos = match config.qos {
        0 => QoS::AtMostOnce,
        1 => QoS::AtLeastOnce,
        other => {
            return Err(Error::Config(format!("`qos` must be 0 or 1, got {other}")));
        }
    };
    let (request_filter, real_filter, guaranteed_levels) =
        parse_request_filter(&config.request_topic)?;

    let response_topic = config
        .response_topic
        .as_deref()
        .map(|raw| TopicTemplate::parse(raw, "response_topic", guaranteed_levels))
        .transpose()?;

    let error_topic = match (&config.error_topic, &config.response_topic) {
        (Some(raw), _) => TopicTemplate::parse(raw, "error_topic", guaranteed_levels)?,
        (None, Some(resp_raw)) => TopicTemplate::parse(
            &format!("{resp_raw}/error"),
            "error_topic",
            guaranteed_levels,
        )?,
        (None, None) => {
            return Err(Error::Config(
                "`error_topic` is required when `response_topic` is omitted".into(),
            ));
        }
    };

    if response_topic
        .as_ref()
        .is_some_and(|t| t.could_match_filter(real_filter))
    {
        return Err(Error::Config(
            "`response_topic` must not match `request_topic` (would cause an infinite loop)".into(),
        ));
    }
    if error_topic.could_match_filter(real_filter) {
        return Err(Error::Config(
            "`error_topic` must not match `request_topic` (would cause an infinite loop)".into(),
        ));
    }

    let drift_topic = match &config.drift_topic {
        Some(raw) => {
            if raw.contains('{') || raw.contains('}') {
                return Err(Error::Config(
                    "invalid `drift_topic`: placeholders are not allowed".into(),
                ));
            }
            if !valid_publish_topic(raw) {
                return Err(Error::Config(
                    "invalid `drift_topic`: not a valid MQTT publish topic".into(),
                ));
            }
            if topic_matches_filter(raw, &config.request_topic) {
                return Err(Error::Config(
                    "`drift_topic` must not match `request_topic` (would cause an infinite loop)"
                        .into(),
                ));
            }
            Some(raw.clone())
        }
        None => None,
    };

    let mut opts = config.connection.options(secrets, true)?;
    opts.set_ack_mode(AckMode::Manual);
    opts.set_session_store(SubscriberSessionStore(opts.session_expiry_interval()));
    let recv_max = u16::try_from(max_concurrency).unwrap_or(u16::MAX);
    opts.set_receive_maximum(Some(recv_max));
    let max_packet = (max_body_bytes as u64)
        .saturating_add(PACKET_HEADER_HEADROOM)
        .min(u64::from(u32::MAX)) as u32;
    opts.set_max_packet_size(Some(max_packet));

    let validated = ValidatedConfig {
        request_topic: config.request_topic.clone(),
        request_filter,
        response_topic,
        error_topic,
        drift_topic,
        qos,
    };
    Ok((validated, opts))
}

/// Aborts the poller task when dropped (e.g. if the server task itself is aborted).
struct AbortOnDrop(tokio::task::JoinHandle<()>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

enum LoopEvent {
    Event(Box<Event>),
    Error {
        message: String,
        resume: oneshot::Sender<()>,
    },
}

struct AckSlot {
    req_id: u64,
    ack: ManualAck,
    ready: bool,
}

enum TaskOutcome {
    Done,
    Cancelled,
    Disconnected,
    Fatal(Error),
}

struct TaskDone {
    req_id: u64,
    generation: u64,
    outcome: TaskOutcome,
}

fn is_puback_success(reason: PubAckReason) -> bool {
    matches!(
        reason,
        PubAckReason::Success | PubAckReason::NoMatchingSubscribers
    )
}

/// Exact wire size of an outgoing MQTT 5 `PUBLISH` packet (accounts for the 2-byte `pkid` when
/// `qos > 0`, which `Publish::new` leaves at `0`).
fn publish_packet_size(
    topic: &str,
    qos: QoS,
    payload: &axum::body::Bytes,
    properties: Option<PublishProperties>,
) -> usize {
    let mut pkt = Publish::new(topic, qos, payload.clone(), properties);
    if qos != QoS::AtMostOnce {
        pkt.pkid = 1;
    }
    pkt.size()
}

/// Dedicated EventLoop poller task: calls `eventloop.poll().await` to completion on every step,
/// never inside a `select!`. Backoff sleeps happen only after `poll()` has returned `Err`.
async fn poll_loop(
    mut eventloop: EventLoop,
    ev_tx: mpsc::UnboundedSender<LoopEvent>,
    broker_max_packet_size: Arc<AtomicU32>,
    timing: Timing,
) {
    let mut connected_once = false;
    let mut backoff = timing.initial_backoff;
    loop {
        match eventloop.poll().await {
            Ok(ev) => {
                if let Event::Incoming(Packet::ConnAck(ref ack)) = ev {
                    connected_once = true;
                    backoff = timing.initial_backoff;
                    let max_pkt = ack
                        .properties
                        .as_ref()
                        .and_then(|p| p.max_packet_size)
                        .unwrap_or(0);
                    broker_max_packet_size.store(max_pkt, Ordering::Release);
                }
                if ev_tx.send(LoopEvent::Event(Box::new(ev))).is_err() {
                    break;
                }
            }
            Err(err) => {
                let message = err.to_string();
                let (resume_tx, resume_rx) = oneshot::channel();
                if ev_tx
                    .send(LoopEvent::Error {
                        message,
                        resume: resume_tx,
                    })
                    .is_err()
                {
                    break;
                }
                if !connected_once {
                    break;
                }
                if resume_rx.await.is_err() {
                    break;
                }
                // Drain any ManualAck enqueued before the dispatcher processed LoopEvent::Error.
                eventloop.clean();
                tokio::select! {
                    () = tokio::time::sleep(backoff) => {}
                    () = ev_tx.closed() => break,
                }
                backoff = backoff.saturating_mul(2).min(timing.max_backoff);
            }
        }
    }
}

/// Runs the MQTT 5 inference transport until `shutdown` resolves or a fatal error occurs.
#[allow(clippy::too_many_arguments)]
pub(super) async fn run(
    handle: ServeHandle,
    guard: Arc<Guard>,
    max_concurrency: usize,
    max_body_bytes: usize,
    drain_limit: Duration,
    config: ValidatedConfig,
    opts: MqttOptions,
    mut drift_rx: Option<mpsc::Receiver<Vec<u8>>>,
    shutdown: impl Future<Output = ()> + Send + 'static,
    timing: Timing,
) -> Result<(), Error> {
    let max_queued = max_concurrency.max(MIN_MAX_QUEUED);
    let client_capacity = max_queued.saturating_mul(2).saturating_add(64);
    let (client, eventloop) = AsyncClient::builder(opts).capacity(client_capacity).build();

    let broker_max_packet_size = Arc::new(AtomicU32::new(0));
    let (ev_tx, mut ev_rx) = mpsc::unbounded_channel();
    let _poller = AbortOnDrop(tokio::spawn(poll_loop(
        eventloop,
        ev_tx,
        Arc::clone(&broker_max_packet_size),
        timing.clone(),
    )));

    let config = Arc::new(config);
    let (done_tx, mut done_rx) = mpsc::unbounded_channel::<TaskDone>();
    let mut loaded_rx = handle.0.loaded.subscribe();
    let mut package_loaded = *loaded_rx.borrow_and_update();

    let mut generation: u64 = 0;
    let mut next_req_id: u64 = 0;
    let mut connected_once = false;
    let mut connected = false;
    let mut subscribed = false;
    let mut ack_queue: VecDeque<AckSlot> = VecDeque::new();
    let mut acks_sent_unflushed: usize = 0;
    let mut in_flight_requests: usize = 0;
    let mut unmatched: u64 = 0;
    let mut dropped_at_limit: u64 = 0;
    let mut consecutive_drops: usize = 0;
    let mut gen_cancel = CancelSource::new();
    let mut shutting_down = false;
    let mut disconnect_sent = false;
    let mut drain_deadline: Option<TokioInstant> = None;
    let mut disconnect_deadline: Option<TokioInstant> = None;

    let mut shutdown = pin!(shutdown);

    loop {
        if shutting_down
            && !disconnect_sent
            && in_flight_requests == 0
            && ack_queue.is_empty()
            && acks_sent_unflushed == 0
        {
            if !connected {
                log_final_unmatched(unmatched);
                return Ok(());
            }
            if client.try_disconnect().is_ok() {
                disconnect_sent = true;
                disconnect_deadline = Some(TokioInstant::now() + timing.disconnect_timeout);
            } else {
                log_final_unmatched(unmatched);
                return Ok(());
            }
        }

        tokio::select! {
            ev = ev_rx.recv() => {
                match ev {
                    None => {
                        if shutting_down && disconnect_sent {
                            return Ok(());
                        }
                        return Err(Error::Runtime("MQTT event loop stopped".into()));
                    }
                    Some(LoopEvent::Event(event)) => {
                        match *event {
                            Event::Incoming(Packet::ConnAck(_)) => {
                                connected_once = true;
                                connected = true;
                                subscribed = false;
                                #[cfg(test)]
                                if let Some(tx) = &timing.hook_tx {
                                    let _ = tx.send(TestHookEvent::ConnAck);
                                }
                                if package_loaded && !shutting_down {
                                    subscribe_request_topic(&client, &config.request_filter)?;
                                    subscribed = true;
                                }
                            }
                            Event::Incoming(Packet::SubAck(suback)) => {
                                for code in suback.return_codes {
                                    if !matches!(code, SubscribeReasonCode::Success(_)) {
                                        return Err(Error::Runtime(format!(
                                            "MQTT broker rejected subscription: {code:?}"
                                        )));
                                    }
                                }
                                tracing::info!(reconnected = generation > 0, "MQTT subscribed");
                                #[cfg(test)]
                                if let Some(tx) = &timing.hook_tx {
                                    let _ = tx.send(TestHookEvent::SubAck);
                                }
                            }
                            Event::Incoming(Packet::PubAck(ack)) => {
                                if is_puback_success(ack.reason) {
                                    consecutive_drops = 0;
                                }
                            }
                            Event::Outgoing(Outgoing::PubAck(pkid)) => {
                                consecutive_drops = 0;
                                acks_sent_unflushed = acks_sent_unflushed.saturating_sub(1);
                                #[cfg(test)]
                                if let Some(tx) = &timing.hook_tx {
                                    let _ = tx.send(TestHookEvent::PubAckFlushed(pkid));
                                }
                                let _ = pkid;
                            }
                            Event::Outgoing(Outgoing::Disconnect) => {
                                if shutting_down {
                                    log_final_unmatched(unmatched);
                                    return Ok(());
                                }
                            }
                            Event::Incoming(Packet::Publish(publish)) => {
                                if shutting_down {
                                    // D7: accept no new requests; they stay unacked on the broker.
                                    #[cfg(test)]
                                    if let Some(tx) = &timing.hook_tx {
                                        let _ = tx.send(TestHookEvent::IgnoredOnShutdown);
                                    }
                                    continue;
                                }
                                let ack = client.prepare_ack(&publish);
                                if ack.is_none() && in_flight_requests >= max_queued {
                                    dropped_at_limit += 1;
                                    if dropped_at_limit.is_power_of_two() {
                                        tracing::warn!(
                                            dropped = dropped_at_limit,
                                            in_flight = in_flight_requests,
                                            max_queued,
                                            "MQTT in-flight limit reached; dropped QoS 0 request"
                                        );
                                    }
                                    continue;
                                }
                                let req_id = next_req_id;
                                next_req_id = next_req_id.wrapping_add(1);

                                let matches = std::str::from_utf8(&publish.topic)
                                    .is_ok_and(|t| topic_matches_filter(t, &config.request_topic));
                                if !matches {
                                    unmatched += 1;
                                    if unmatched.is_power_of_two() {
                                        tracing::warn!(
                                            unmatched,
                                            "dropped MQTT message outside configured `request_topic`"
                                        );
                                    }
                                    if let Some(ack) = ack {
                                        ack_queue.push_back(AckSlot {
                                            req_id,
                                            ack,
                                            ready: true,
                                        });
                                        flush_ready_acks(
                                            &client,
                                            &mut ack_queue,
                                            &mut acks_sent_unflushed,
                                        )?;
                                    }
                                    continue;
                                }

                                if let Some(ack) = ack {
                                    ack_queue.push_back(AckSlot {
                                        req_id,
                                        ack,
                                        ready: false,
                                    });
                                }
                                in_flight_requests += 1;
                                tokio::spawn(handle_request(RequestTask {
                                    req_id,
                                    generation,
                                    publish,
                                    handle: handle.clone(),
                                    guard: Arc::clone(&guard),
                                    max_body_bytes,
                                    config: Arc::clone(&config),
                                    client: client.clone(),
                                    broker_max_packet_size: Arc::clone(&broker_max_packet_size),
                                    wait_cancel: gen_cancel.token(),
                                    done_tx: done_tx.clone(),
                                }));
                            }
                            _ => {}
                        }
                    }
                    Some(LoopEvent::Error { message, resume }) => {
                        if !connected_once {
                            return Err(Error::Runtime(format!(
                                "MQTT connection failed: {message}"
                            )));
                        }
                        let had_in_flight = in_flight_requests > 0 || !ack_queue.is_empty();
                        generation = generation.wrapping_add(1);
                        connected = false;
                        subscribed = false;
                        acks_sent_unflushed = 0;
                        ack_queue.clear();
                        gen_cancel.cancel();
                        gen_cancel = CancelSource::new();
                        if had_in_flight {
                            consecutive_drops += 1;
                            if consecutive_drops >= MAX_CONSECUTIVE_DROPS {
                                return Err(Error::Runtime(format!(
                                    "MQTT connection dropped {consecutive_drops} consecutive times while requests were in flight: {message}"
                                )));
                            }
                        }
                        if shutting_down && in_flight_requests == 0 {
                            return Ok(());
                        }
                        tracing::warn!(
                            error = %message,
                            generation,
                            "MQTT connection lost, reconnecting"
                        );
                        let _ = resume.send(());
                    }
                }
            }
            Some(done) = done_rx.recv() => {
                in_flight_requests = in_flight_requests.saturating_sub(1);
                match done.outcome {
                    TaskOutcome::Fatal(err) => return Err(err),
                    TaskOutcome::Done => {
                        if done.generation == generation {
                            if let Some(slot) =
                                ack_queue.iter_mut().find(|s| s.req_id == done.req_id)
                            {
                                slot.ready = true;
                            }
                            flush_ready_acks(&client, &mut ack_queue, &mut acks_sent_unflushed)?;
                        }
                    }
                    TaskOutcome::Cancelled | TaskOutcome::Disconnected => {}
                }
            }
            Some(payload) = recv_opt(&mut drift_rx), if !shutting_down => {
                if let Some(drift_topic) = &config.drift_topic {
                    publish_drift_best_effort(
                        &client,
                        drift_topic,
                        config.qos,
                        payload,
                        connected,
                        &broker_max_packet_size,
                    );
                }
            }
            changed = loaded_rx.changed(), if !package_loaded => {
                if changed.is_ok() && *loaded_rx.borrow_and_update() {
                    package_loaded = true;
                    if connected && !subscribed && !shutting_down {
                        subscribe_request_topic(&client, &config.request_filter)?;
                        subscribed = true;
                    }
                } else if changed.is_err() {
                    package_loaded = true;
                }
            }
            () = &mut shutdown, if !shutting_down => {
                shutting_down = true;
                drain_deadline = Some(TokioInstant::now() + drain_limit);
            }
            () = sleep_until_opt(drain_deadline), if shutting_down && !disconnect_sent => {
                tracing::warn!(
                    in_flight = in_flight_requests,
                    "shutdown: MQTT requests still running after {drain_limit:?}, disconnecting"
                );
                if connected && client.try_disconnect_now().is_ok() {
                    disconnect_sent = true;
                    disconnect_deadline = Some(TokioInstant::now() + timing.disconnect_timeout);
                } else {
                    return Ok(());
                }
            }
            () = sleep_until_opt(disconnect_deadline), if disconnect_sent => {
                return Ok(());
            }
        }
    }
}

fn log_final_unmatched(unmatched: u64) {
    if unmatched > 0 && !unmatched.is_power_of_two() {
        tracing::warn!(
            unmatched,
            "dropped MQTT messages outside configured `request_topic`"
        );
    }
}

async fn recv_opt<T>(rx: &mut Option<mpsc::Receiver<T>>) -> Option<T> {
    match rx {
        Some(rx) => rx.recv().await,
        None => std::future::pending().await,
    }
}

async fn sleep_until_opt(deadline: Option<TokioInstant>) {
    match deadline {
        Some(at) => tokio::time::sleep_until(at).await,
        None => std::future::pending().await,
    }
}

fn subscribe_request_topic(
    client: &AsyncClient,
    filter: &ValidatedTopicFilter,
) -> Result<(), Error> {
    let sub = SubscribeFilterInput::validated(filter.clone(), QoS::AtLeastOnce)
        .retain_forward_rule(RetainForwardRule::OnNewSubscribe);
    client
        .try_subscribe_many([sub])
        .map_err(|e| Error::Runtime(format!("MQTT subscribe failed: {e}")))
}

fn flush_ready_acks(
    client: &AsyncClient,
    ack_queue: &mut VecDeque<AckSlot>,
    acks_sent_unflushed: &mut usize,
) -> Result<(), Error> {
    while ack_queue.front().is_some_and(|s| s.ready) {
        if let Some(slot) = ack_queue.pop_front() {
            client
                .try_manual_ack(slot.ack)
                .map_err(|e| Error::Runtime(format!("MQTT PUBACK enqueue failed: {e}")))?;
            *acks_sent_unflushed += 1;
        }
    }
    Ok(())
}

fn publish_drift_best_effort(
    client: &AsyncClient,
    topic: &str,
    qos: QoS,
    payload: Vec<u8>,
    connected: bool,
    broker_max_packet_size: &AtomicU32,
) {
    if !connected {
        tracing::warn!("MQTT drift event dropped: broker disconnected");
        return;
    }
    let payload = axum::body::Bytes::from(payload);
    let max_pkt = broker_max_packet_size.load(Ordering::Acquire);
    if max_pkt > 0 && publish_packet_size(topic, qos, &payload, None) > max_pkt as usize {
        tracing::warn!("MQTT drift event dropped: exceeds broker max_packet_size");
        return;
    }
    match client.try_publish_tracked(topic, payload, PublishOptions::new(qos)) {
        Ok(notice) => {
            tokio::spawn(async move {
                if let Err(e) = notice.wait_completion_async().await {
                    tracing::warn!(error = %e, "MQTT drift event delivery failed");
                }
            });
        }
        Err(e) => {
            tracing::warn!(error = %e, "MQTT drift event dropped");
        }
    }
}

struct RequestTask {
    req_id: u64,
    generation: u64,
    publish: Publish,
    handle: ServeHandle,
    guard: Arc<Guard>,
    max_body_bytes: usize,
    config: Arc<ValidatedConfig>,
    client: AsyncClient,
    broker_max_packet_size: Arc<AtomicU32>,
    wait_cancel: CancelToken,
    done_tx: mpsc::UnboundedSender<TaskDone>,
}

fn reply_properties(publish: &Publish, req_topic: &str) -> PublishProperties {
    if let Some(corr) = publish
        .properties
        .as_ref()
        .and_then(|p| p.correlation_data.clone())
    {
        PublishProperties {
            correlation_data: Some(corr),
            ..Default::default()
        }
    } else {
        PublishProperties {
            user_properties: vec![
                ("request_topic".to_owned(), req_topic.to_owned()),
                ("request_packet_id".to_owned(), publish.pkid.to_string()),
            ],
            ..Default::default()
        }
    }
}

fn error_body(status: u16, msg: &str) -> axum::body::Bytes {
    let bytes = serde_json::to_vec(&json!({ "error": msg, "status": status }))
        .unwrap_or_else(|_| b"{\"error\":\"internal error\",\"status\":500}".to_vec());
    axum::body::Bytes::from(bytes)
}

enum PublishOutcome {
    Ok,
    TooLarge,
    Rejected(PubAckReason),
    Disconnected,
    Fatal(Error),
}

async fn publish_with_retry(
    client: &AsyncClient,
    broker_max_packet_size: &AtomicU32,
    topic: &str,
    qos: QoS,
    payload: axum::body::Bytes,
    props: Option<PublishProperties>,
) -> PublishOutcome {
    loop {
        let max_pkt = broker_max_packet_size.load(Ordering::Acquire);
        if max_pkt > 0
            && publish_packet_size(topic, qos, &payload, props.clone()) > max_pkt as usize
        {
            return PublishOutcome::TooLarge;
        }
        let mut pub_opts = PublishOptions::new(qos);
        if let Some(p) = props.clone() {
            pub_opts = pub_opts.properties(p);
        }
        let notice = match client
            .publish_tracked(topic, payload.clone(), pub_opts)
            .await
        {
            Ok(n) => n,
            Err(ClientError::RequestChannelDisconnected(_)) => {
                return PublishOutcome::Disconnected;
            }
            Err(e) => {
                return PublishOutcome::Fatal(Error::Runtime(format!(
                    "MQTT publish enqueue failed: {e}"
                )));
            }
        };
        match notice.wait_completion_async().await {
            Ok(()) => return PublishOutcome::Ok,
            Err(
                PublishNoticeError::SessionReset
                | PublishNoticeError::Recv
                | PublishNoticeError::Qos0NotFlushed,
            ) => {
                // D4: broker lost the session/request too; republish the response.
                tracing::warn!("MQTT publish interrupted by session reset or disconnect, retrying");
            }
            Err(PublishNoticeError::V5PubAck(reason)) => {
                return PublishOutcome::Rejected(reason);
            }
            Err(e) => {
                return PublishOutcome::Fatal(Error::Runtime(format!("MQTT publish failed: {e}")));
            }
        }
    }
}

/// Publishes an error payload to the configured `error_topic` (always a configured topic: a broker
/// rejection is fatal per D5). If `error_topic` is invalid or the error still exceeds
/// `broker_max_packet_size` even without properties, logs a warning without the topic and acks the
/// request so one bad message cannot stall or crash-loop the server.
async fn publish_error(
    client: &AsyncClient,
    broker_max_packet_size: &AtomicU32,
    error_topic: &str,
    qos: QoS,
    status: u16,
    msg: &str,
    props: PublishProperties,
) -> (usize, TaskOutcome) {
    if !valid_publish_topic(error_topic) {
        tracing::warn!(
            status,
            "MQTT error response dropped: rendered error_topic is invalid"
        );
        return (0, TaskOutcome::Done);
    }
    let body = error_body(status, msg);
    let len = body.len();
    let res = match publish_with_retry(
        client,
        broker_max_packet_size,
        error_topic,
        qos,
        body.clone(),
        Some(props),
    )
    .await
    {
        PublishOutcome::TooLarge => {
            // Retry without properties if correlation/user properties pushed it over max_packet_size.
            publish_with_retry(client, broker_max_packet_size, error_topic, qos, body, None).await
        }
        other => other,
    };
    match res {
        PublishOutcome::Ok => (len, TaskOutcome::Done),
        PublishOutcome::Disconnected => (0, TaskOutcome::Disconnected),
        PublishOutcome::Rejected(reason) => (
            0,
            TaskOutcome::Fatal(Error::Runtime(format!(
                "MQTT broker rejected publish on configured error topic: {reason:?}"
            ))),
        ),
        PublishOutcome::TooLarge => {
            tracing::warn!(
                status,
                "MQTT error response dropped: exceeds broker max_packet_size"
            );
            (0, TaskOutcome::Done)
        }
        PublishOutcome::Fatal(e) => (0, TaskOutcome::Fatal(e)),
    }
}

async fn handle_request(task: RequestTask) {
    // D2 & D7: await concurrency permit outside the request timeout; cancel while waiting on drop.
    let permit = tokio::select! {
        biased;
        () = task.wait_cancel.cancelled() => {
            let _ = task.done_tx.send(TaskDone {
                req_id: task.req_id,
                generation: task.generation,
                outcome: TaskOutcome::Cancelled,
            });
            return;
        }
        res = Arc::clone(&task.guard.permits).acquire_owned() => {
            match res {
                Ok(p) => Arc::new(p),
                Err(_) => {
                    let _ = task.done_tx.send(TaskDone {
                        req_id: task.req_id,
                        generation: task.generation,
                        outcome: TaskOutcome::Cancelled,
                    });
                    return;
                }
            }
        }
    };

    let start = Instant::now();
    let _in_flight = task.guard.metrics.in_flight();
    let req_bytes = task.publish.payload.len();
    let req_topic = std::str::from_utf8(&task.publish.topic).unwrap_or_default();
    let req_levels: Vec<&str> = req_topic.split('/').collect();
    let props = reply_properties(&task.publish, req_topic);
    let error_topic = task.config.error_topic.render(&req_levels);

    // Resolve response target (configured template vs requester MQTT 5 response_topic).
    let target: Result<(String, bool), (u16, String)> = match &task.config.response_topic {
        Some(tmpl) => {
            let rendered = tmpl.render(&req_levels);
            if valid_publish_topic(&rendered) {
                Ok((rendered, true))
            } else {
                Err((
                    StatusCode::BAD_REQUEST.as_u16(),
                    "rendered response topic is invalid".into(),
                ))
            }
        }
        None => match task
            .publish
            .properties
            .as_ref()
            .and_then(|p| p.response_topic.as_deref())
        {
            None => Err((
                StatusCode::BAD_REQUEST.as_u16(),
                "missing MQTT 5 response topic".into(),
            )),
            Some(t) if !valid_publish_topic(t) => Err((
                StatusCode::BAD_REQUEST.as_u16(),
                "invalid MQTT 5 response topic".into(),
            )),
            Some(t) if topic_matches_filter(t, &task.config.request_topic) => Err((
                StatusCode::BAD_REQUEST.as_u16(),
                "MQTT 5 response topic matches request_topic".into(),
            )),
            Some(t) => Ok((t.to_owned(), false)),
        },
    };

    let (mut status, mut resp_bytes, outcome): (u16, usize, TaskOutcome) = if req_bytes
        > task.max_body_bytes
    {
        drop(permit);
        let code = StatusCode::PAYLOAD_TOO_LARGE.as_u16();
        let (len, out) = publish_error(
            &task.client,
            &task.broker_max_packet_size,
            &error_topic,
            task.config.qos,
            code,
            "request body exceeds max_body_bytes",
            props,
        )
        .await;
        (code, len, out)
    } else {
        match target {
            Err((code, msg)) => {
                drop(permit);
                let (len, out) = publish_error(
                    &task.client,
                    &task.broker_max_packet_size,
                    &error_topic,
                    task.config.qos,
                    code,
                    &msg,
                    props,
                )
                .await;
                (code, len, out)
            }
            Ok((resp_topic, configured_topic)) => {
                let body = task.publish.payload.clone();
                let pred =
                    tokio::time::timeout(task.guard.timeout, answer(&task.handle, body, permit))
                        .await;
                match pred {
                    Ok(Ok(val)) => match serde_json::to_vec(&val) {
                        Ok(bytes) => {
                            let bytes = axum::body::Bytes::from(bytes);
                            let len = bytes.len();
                            match publish_with_retry(
                                &task.client,
                                &task.broker_max_packet_size,
                                &resp_topic,
                                task.config.qos,
                                bytes,
                                Some(props.clone()),
                            )
                            .await
                            {
                                PublishOutcome::Ok => {
                                    (StatusCode::OK.as_u16(), len, TaskOutcome::Done)
                                }
                                PublishOutcome::TooLarge => {
                                    let code = StatusCode::INTERNAL_SERVER_ERROR.as_u16();
                                    let (err_len, out) = publish_error(
                                        &task.client,
                                        &task.broker_max_packet_size,
                                        &error_topic,
                                        task.config.qos,
                                        code,
                                        "response exceeds broker max_packet_size",
                                        props,
                                    )
                                    .await;
                                    (code, err_len, out)
                                }
                                PublishOutcome::Rejected(reason) if configured_topic => (
                                    StatusCode::INTERNAL_SERVER_ERROR.as_u16(),
                                    0,
                                    TaskOutcome::Fatal(Error::Runtime(format!(
                                        "MQTT broker rejected publish on configured response topic: {reason:?}"
                                    ))),
                                ),
                                PublishOutcome::Rejected(reason) => {
                                    let code = StatusCode::BAD_REQUEST.as_u16();
                                    let (err_len, out) = publish_error(
                                        &task.client,
                                        &task.broker_max_packet_size,
                                        &error_topic,
                                        task.config.qos,
                                        code,
                                        &format!("broker rejected response topic: {reason:?}"),
                                        props,
                                    )
                                    .await;
                                    (code, err_len, out)
                                }
                                PublishOutcome::Disconnected => (
                                    StatusCode::INTERNAL_SERVER_ERROR.as_u16(),
                                    0,
                                    TaskOutcome::Disconnected,
                                ),
                                PublishOutcome::Fatal(e) => (
                                    StatusCode::INTERNAL_SERVER_ERROR.as_u16(),
                                    0,
                                    TaskOutcome::Fatal(e),
                                ),
                            }
                        }
                        Err(e) => {
                            tracing::warn!(error = %e, "failed to serialize prediction");
                            let code = StatusCode::INTERNAL_SERVER_ERROR.as_u16();
                            let (len, out) = publish_error(
                                &task.client,
                                &task.broker_max_packet_size,
                                &error_topic,
                                task.config.qos,
                                code,
                                "prediction failed",
                                props,
                            )
                            .await;
                            (code, len, out)
                        }
                    },
                    Ok(Err((code, msg))) => {
                        let code = code.as_u16();
                        let (len, out) = publish_error(
                            &task.client,
                            &task.broker_max_packet_size,
                            &error_topic,
                            task.config.qos,
                            code,
                            &msg,
                            props,
                        )
                        .await;
                        (code, len, out)
                    }
                    Err(_) => {
                        let code = StatusCode::GATEWAY_TIMEOUT.as_u16();
                        let (len, out) = publish_error(
                            &task.client,
                            &task.broker_max_packet_size,
                            &error_topic,
                            task.config.qos,
                            code,
                            "request timed out",
                            props,
                        )
                        .await;
                        (code, len, out)
                    }
                }
            }
        }
    };

    if matches!(outcome, TaskOutcome::Disconnected) {
        status = StatusCode::INTERNAL_SERVER_ERROR.as_u16();
        resp_bytes = 0;
    }

    task.guard
        .metrics
        .request("mqtt", status.to_string(), start.elapsed().as_secs_f64());
    tracing::info!(
        transport = "mqtt",
        status,
        latency_ms = start.elapsed().as_millis() as u64,
        req_bytes,
        resp_bytes,
        "request"
    );

    let _ = task.done_tx.send(TaskDone {
        req_id: task.req_id,
        generation: task.generation,
        outcome,
    });
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::path::Path;
    use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};
    use std::sync::{Arc, Mutex};

    use mallops_core::{
        Artifact, ArtifactId, ArtifactKind, BoxFuture, Manifest, MemorySecretProvider,
        PayloadSource, RelPath, Secret,
    };
    use rumqttc::mqttbytes::v5::{ConnAck, ConnAckProperties, ConnectReturnCode, PubAck, SubAck};
    use serde_json::Value;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::sync::Notify;

    use super::*;
    use crate::PROFILE_FILE;
    use crate::mqtt::test_broker;
    use crate::predictor::{LoadedPredictor, PredictInput, Predictor, PredictorRegistry};
    use crate::serve::tests::{
        MOCK, call, global_sink, mock_package, new_store, package_with, predictors, put,
    };
    use crate::serve::{ServeOptions, Server};

    const WAIT: Duration = Duration::from_secs(5);

    fn cfg_json(v: Value) -> MqttConfig {
        serde_json::from_value(v).unwrap()
    }

    fn base_cfg(port: u16, client_id: &str) -> MqttConfig {
        cfg_json(json!({
            "connection": {
                "url": format!("mqtt://127.0.0.1:{port}"),
                "client_id": client_id,
            },
            "request_topic": "sensors/+/readings",
            "response_topic": "predictions/{topic.1}",
        }))
    }

    fn fast_timing() -> (Timing, mpsc::UnboundedReceiver<TestHookEvent>) {
        let (tx, rx) = mpsc::unbounded_channel();
        (
            Timing {
                initial_backoff: Duration::from_millis(15),
                max_backoff: Duration::from_millis(60),
                disconnect_timeout: Duration::from_secs(2),
                hook_tx: Some(tx),
            },
            rx,
        )
    }

    async fn wait_hook(
        rx: &mut mpsc::UnboundedReceiver<TestHookEvent>,
        want: TestHookEvent,
    ) -> Vec<TestHookEvent> {
        let mut seen = Vec::new();
        tokio::time::timeout(WAIT, async {
            loop {
                let ev = rx.recv().await.expect("hook channel closed");
                seen.push(ev);
                if ev == want {
                    return;
                }
            }
        })
        .await
        .unwrap_or_else(|_| panic!("timed out waiting for {want:?}; seen: {seen:?}"));
        seen
    }

    /// Real MQTT 5 client connected to `rumqttd` for end-to-end tests.
    struct TestClient {
        client: AsyncClient,
        rx: mpsc::UnboundedReceiver<Publish>,
        _poller: AbortOnDrop,
    }

    impl TestClient {
        async fn connect(port: u16, client_id: &str, filters: &[&str]) -> Self {
            let mut opts = MqttOptions::new(client_id, ("127.0.0.1", port));
            opts.set_clean_start(true);
            let (client, mut el) = AsyncClient::builder(opts).capacity(64).build();
            let (sub_tx, sub_rx) = oneshot::channel::<()>();
            let (msg_tx, msg_rx) = mpsc::unbounded_channel();

            let mut sub_tx = if !filters.is_empty() {
                let inputs: Vec<_> = filters
                    .iter()
                    .map(|f| SubscribeFilterInput::new(*f, QoS::AtLeastOnce))
                    .collect();
                client.subscribe_many(inputs).await.unwrap();
                Some(sub_tx)
            } else {
                let _ = sub_tx.send(());
                None
            };
            let poller = tokio::spawn(async move {
                loop {
                    match el.poll().await {
                        Ok(Event::Incoming(Packet::SubAck(_))) => {
                            if let Some(tx) = sub_tx.take() {
                                let _ = tx.send(());
                            }
                        }
                        Ok(Event::Incoming(Packet::Publish(p))) => {
                            if msg_tx.send(p).is_err() {
                                break;
                            }
                        }
                        Ok(_) => {}
                        Err(_) => break,
                    }
                }
            });

            tokio::time::timeout(WAIT, sub_rx)
                .await
                .expect("test client SUBACK timeout")
                .expect("test client poller died before SUBACK");

            Self {
                client,
                rx: msg_rx,
                _poller: AbortOnDrop(poller),
            }
        }

        async fn publish(
            &self,
            topic: &str,
            payload: impl Into<Vec<u8>>,
            props: Option<PublishProperties>,
        ) {
            let mut opts = PublishOptions::new(QoS::AtLeastOnce);
            if let Some(p) = props {
                opts = opts.properties(p);
            }
            let notice = self
                .client
                .publish_tracked(topic, payload.into(), opts)
                .await
                .unwrap();
            tokio::time::timeout(WAIT, notice.wait_completion_async())
                .await
                .expect("test publish PUBACK timeout")
                .expect("test publish rejected");
        }

        async fn recv(&mut self) -> Publish {
            tokio::time::timeout(WAIT, self.rx.recv())
                .await
                .expect("test client recv timeout")
                .expect("test client channel closed")
        }
    }

    /// Predictor whose rows with `"gate": true` wait on a `Notify` so tests synchronize without sleeps.
    struct GatedPredictor {
        started: Arc<Notify>,
        release: Arc<Notify>,
        calls: Arc<AtomicUsize>,
    }

    impl Predictor for GatedPredictor {
        fn flavors(&self) -> &[&str] {
            &[MOCK]
        }
        fn executes_code(&self) -> bool {
            false
        }
        fn load<'a>(
            &'a self,
            _: &'a Artifact,
            dir: &'a Path,
        ) -> BoxFuture<'a, Result<Box<dyn LoadedPredictor>, Error>> {
            let file = dir.join("data");
            let started = Arc::clone(&self.started);
            let release = Arc::clone(&self.release);
            let calls = Arc::clone(&self.calls);
            Box::pin(async move {
                Ok(Box::new(GatedLoaded {
                    file,
                    started,
                    release,
                    calls,
                }) as Box<dyn LoadedPredictor>)
            })
        }
    }

    struct GatedLoaded {
        file: std::path::PathBuf,
        started: Arc<Notify>,
        release: Arc<Notify>,
        calls: Arc<AtomicUsize>,
    }

    impl LoadedPredictor for GatedLoaded {
        fn predict(&self, input: PredictInput) -> BoxFuture<'_, Result<PredictInput, Error>> {
            self.calls.fetch_add(1, AtomicOrdering::SeqCst);
            Box::pin(async move {
                let PredictInput::Json(row) = input else {
                    return Err(Error::Runtime("json only".into()));
                };
                if row.get("gate").and_then(Value::as_bool) == Some(true) {
                    self.started.notify_one();
                    self.release.notified().await;
                }
                let answer = std::fs::read_to_string(&self.file).unwrap();
                let mut out = json!({ "answer": answer });
                if let Some(id) = row.get("id") {
                    out["id"] = id.clone();
                }
                Ok(PredictInput::Json(out))
            })
        }
        fn predict_batch(
            &self,
            inputs: Vec<PredictInput>,
        ) -> BoxFuture<'_, Result<Vec<PredictInput>, Error>> {
            Box::pin(async move {
                let mut out = Vec::with_capacity(inputs.len());
                for i in inputs {
                    out.push(self.predict(i).await?);
                }
                Ok(out)
            })
        }
    }

    fn gated_predictors() -> (
        PredictorRegistry,
        Arc<Notify>,
        Arc<Notify>,
        Arc<AtomicUsize>,
    ) {
        let started = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let calls = Arc::new(AtomicUsize::new(0));
        let mut r = PredictorRegistry::new();
        r.register(Arc::new(GatedPredictor {
            started: Arc::clone(&started),
            release: Arc::clone(&release),
            calls: Arc::clone(&calls),
        }))
        .unwrap();
        (r, started, release, calls)
    }

    /// Minimal fake MQTT 5 broker connection using `rumqttc`'s v5 packet codec.
    struct FakeBrokerConn {
        stream: TcpStream,
        buf: axum::body::Bytes,
    }

    impl FakeBrokerConn {
        fn new(stream: TcpStream) -> Self {
            Self {
                stream,
                buf: axum::body::Bytes::new(),
            }
        }

        async fn read_packet(&mut self) -> Option<Packet> {
            let mut tmp = [0u8; 4096];
            // Seed with 1 byte so `Bytes::from(Vec)` allocates a unique buffer that `try_into_mut`
            // accepts (an empty Vec becomes a static Bytes).
            let mut buf = axum::body::Bytes::from(vec![0u8]).try_into_mut().unwrap();
            buf.clear();
            buf.extend_from_slice(&std::mem::take(&mut self.buf));
            loop {
                match Packet::read(&mut buf, None) {
                    Ok(pkt) => {
                        self.buf = buf.freeze();
                        return Some(pkt);
                    }
                    Err(rumqttc::mqttbytes::Error::InsufficientBytes(_)) => {
                        let n = tokio::time::timeout(WAIT, self.stream.read(&mut tmp))
                            .await
                            .expect("fake broker read timeout")
                            .expect("fake broker read io error");
                        if n == 0 {
                            self.buf = buf.freeze();
                            return None;
                        }
                        buf.extend_from_slice(&tmp[..n]);
                    }
                    Err(e) => panic!("fake broker decode error: {e:?}"),
                }
            }
        }

        async fn write_packet(&mut self, pkt: Packet) {
            let mut out = axum::body::Bytes::from(vec![0u8]).try_into_mut().unwrap();
            out.clear();
            pkt.write(&mut out, None).unwrap();
            self.stream.write_all(&out).await.unwrap();
            self.stream.flush().await.unwrap();
        }

        async fn accept_connect(
            &mut self,
            session_present: bool,
            max_packet_size: Option<u32>,
        ) -> rumqttc::mqttbytes::v5::Connect {
            let pkt = self.read_packet().await.expect("expected CONNECT");
            let Packet::Connect(connect, _, _) = pkt else {
                panic!("expected CONNECT, got {pkt:?}");
            };
            let props = max_packet_size.map(|max| ConnAckProperties {
                session_expiry_interval: None,
                receive_max: None,
                max_qos: None,
                retain_available: None,
                max_packet_size: Some(max),
                assigned_client_identifier: None,
                topic_alias_max: None,
                reason_string: None,
                user_properties: Vec::new(),
                wildcard_subscription_available: None,
                subscription_identifiers_available: None,
                shared_subscription_available: None,
                server_keep_alive: None,
                response_information: None,
                server_reference: None,
                authentication_method: None,
                authentication_data: None,
            });
            self.write_packet(Packet::ConnAck(ConnAck {
                session_present,
                code: ConnectReturnCode::Success,
                properties: props,
            }))
            .await;
            connect
        }

        async fn accept_subscribe(&mut self, code: SubscribeReasonCode) -> rumqttc::Subscribe {
            let pkt = self.read_packet().await.expect("expected SUBSCRIBE");
            let Packet::Subscribe(sub) = pkt else {
                panic!("expected SUBSCRIBE, got {pkt:?}");
            };
            self.write_packet(Packet::SubAck(SubAck {
                pkid: sub.pkid,
                return_codes: vec![code],
                properties: None,
            }))
            .await;
            sub
        }

        async fn send_request(
            &mut self,
            pkid: u16,
            topic: &str,
            payload: &[u8],
            props: Option<PublishProperties>,
        ) {
            let mut p = Publish::new(topic, QoS::AtLeastOnce, payload.to_vec(), props);
            p.pkid = pkid;
            self.write_packet(Packet::Publish(p)).await;
        }

        async fn send_qos0_request(
            &mut self,
            topic: &str,
            payload: &[u8],
            props: Option<PublishProperties>,
        ) {
            let p = Publish::new(topic, QoS::AtMostOnce, payload.to_vec(), props);
            self.write_packet(Packet::Publish(p)).await;
        }

        async fn send_puback(&mut self, pkid: u16, reason: PubAckReason) {
            let mut ack = PubAck::new(pkid, None);
            ack.reason = reason;
            self.write_packet(Packet::PubAck(ack)).await;
        }
    }

    async fn start_server(
        server: Server,
        cfg: MqttConfig,
        metrics: Option<TcpListener>,
    ) -> (
        oneshot::Sender<()>,
        tokio::task::JoinHandle<Result<(), Error>>,
        mpsc::UnboundedReceiver<TestHookEvent>,
    ) {
        global_sink();
        let (timing, hook_rx) = fast_timing();
        let (stop_tx, stop_rx) = oneshot::channel();
        let task = tokio::spawn(async move {
            let secrets = MemorySecretProvider::default();
            server
                .run_mqtt_inner(
                    &cfg,
                    &secrets,
                    metrics,
                    async {
                        let _ = stop_rx.await;
                    },
                    timing,
                )
                .await
        });
        (stop_tx, task, hook_rx)
    }

    /// Test 1: reading on `sensors/a/readings` -> prediction on `predictions/a` with the same
    /// `correlation_data`, plus `/metrics` counter and INFO log without topic or body.
    #[tokio::test]
    async fn mqtt_predict_copies_correlation_data_updates_metrics_and_logs_without_body() {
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

        let port = test_broker::start();
        let store = new_store();
        let pkg = mock_package(&store, MOCK, "ok-pred").await;
        let opts = ServeOptions {
            auth_token: Some(Secret::new("scrape-tok")),
            ..ServeOptions::default()
        };
        let srv = Server::load(store.as_ref(), &pkg, &predictors(), opts)
            .await
            .unwrap();
        let metrics_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let metrics_addr = metrics_listener.local_addr().unwrap();

        let mut client = TestClient::connect(port, "t1-cli", &["predictions/#"]).await;
        let (stop, task, mut hook_rx) =
            start_server(srv, base_cfg(port, "t1-srv"), Some(metrics_listener)).await;
        wait_hook(&mut hook_rx, TestHookEvent::SubAck).await;

        let logs: Arc<Mutex<Vec<u8>>> = Arc::new(Mutex::new(Vec::new()));
        let writer = Arc::clone(&logs);
        let sub = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_max_level(tracing::Level::INFO)
            .with_writer(move || SharedBuf(Arc::clone(&writer)))
            .finish();
        let _guard = tracing::subscriber::set_default(sub);

        let corr = axum::body::Bytes::from_static(b"corr-42");
        client
            .publish(
                "sensors/a/readings",
                br#"{"id":"secret-row-value"}"#,
                Some(PublishProperties {
                    correlation_data: Some(corr.clone()),
                    ..Default::default()
                }),
            )
            .await;

        let resp = client.recv().await;
        assert_eq!(std::str::from_utf8(&resp.topic).unwrap(), "predictions/a");
        let body: Value = serde_json::from_slice(&resp.payload).unwrap();
        assert_eq!(body, json!({"answer": "ok-pred", "id": "secret-row-value"}));
        let props = resp.properties.expect("expected response properties");
        assert_eq!(props.correlation_data, Some(corr));
        assert!(props.user_properties.is_empty());

        // Wait for the request's PUBACK to flush so metrics/logs have finished recording.
        wait_hook(&mut hook_rx, TestHookEvent::PubAckFlushed(1)).await;

        // Verify /metrics requires Bearer token and reports route="mqtt",status="200".
        let (unauth, _, _) = call(metrics_addr, "GET", "/metrics", &[], "").await;
        assert_eq!(unauth, 401);
        let (status, _, metrics_body) = call(
            metrics_addr,
            "GET",
            "/metrics",
            &[("Authorization", "Bearer scrape-tok")],
            "",
        )
        .await;
        assert_eq!(status, 200);
        assert!(
            metrics_body
                .contains("mallops_serve_requests_total{route=\"mqtt\",status=\"200\"} 1\n"),
            "missing mqtt metric:\n{metrics_body}"
        );

        stop.send(()).unwrap();
        task.await.unwrap().unwrap();
        drop(_guard);

        let text = String::from_utf8(logs.lock().unwrap().clone()).unwrap();
        for want in ["transport=\"mqtt\"", "status=200", "latency_ms="] {
            assert!(text.contains(want), "missing {want} in logs:\n{text}");
        }
        assert!(
            !text.contains("sensors/a/readings") && !text.contains("secret-row-value"),
            "topic or body leaked into logs:\n{text}"
        );
    }

    /// Outbound QoS 0: request PUBACK is sent after the QoS 0 response is flushed on the wire
    /// (with no PUBACK from the broker for the response).
    #[tokio::test]
    async fn mqtt_qos0_outbound_flushes_and_acks_request() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let store = new_store();
        let pkg = mock_package(&store, MOCK, "q0").await;
        let srv = Server::load(store.as_ref(), &pkg, &predictors(), ServeOptions::default())
            .await
            .unwrap();
        let mut cfg = base_cfg(port, "tq0-srv");
        cfg.qos = 0;

        let broker = tokio::spawn(async move {
            let (s, _) = listener.accept().await.unwrap();
            let mut c = FakeBrokerConn::new(s);
            c.accept_connect(false, None).await;
            c.accept_subscribe(SubscribeReasonCode::Success(QoS::AtLeastOnce))
                .await;
            c.send_request(1, "sensors/a/readings", br#"{"id":7}"#, None)
                .await;

            let Packet::Publish(resp) = c.read_packet().await.unwrap() else {
                panic!("expected QoS 0 response PUBLISH");
            };
            assert_eq!(std::str::from_utf8(&resp.topic).unwrap(), "predictions/a");
            assert_eq!(resp.qos, QoS::AtMostOnce);
            assert_eq!(resp.pkid, 0);
            assert_eq!(
                serde_json::from_slice::<Value>(&resp.payload).unwrap(),
                json!({"answer": "q0", "id": 7})
            );

            // No PUBACK sent for the QoS 0 response: server still acks the QoS 1 request.
            let Packet::PubAck(ack) = c.read_packet().await.unwrap() else {
                panic!("expected request PUBACK");
            };
            assert_eq!(ack.pkid, 1);
            c
        });

        let (stop, task, _) = start_server(srv, cfg, None).await;
        let mut c = broker.await.unwrap();
        stop.send(()).unwrap();
        let _ = c.read_packet().await;
        task.await.unwrap().unwrap();
    }

    /// Test 2: no `correlation_data` -> `request_topic` + `request_packet_id` user properties;
    /// requester MQTT 5 response topic used when `response_topic` is omitted; missing, invalid, or
    /// looping response topic -> `error_topic`.
    #[tokio::test]
    async fn mqtt_user_properties_and_requester_response_topic() {
        let port = test_broker::start();
        let store = new_store();
        let pkg = mock_package(&store, MOCK, "v2").await;
        let srv = Server::load(store.as_ref(), &pkg, &predictors(), ServeOptions::default())
            .await
            .unwrap();
        let cfg = cfg_json(json!({
            "connection": { "url": format!("mqtt://127.0.0.1:{port}"), "client_id": "t2-srv" },
            "request_topic": "sensors/+/readings",
            "error_topic": "errors/{topic.1}",
        }));

        let mut client = TestClient::connect(port, "t2-cli", &["custom/#", "errors/#"]).await;
        let (stop, task, mut hook_rx) = start_server(srv, cfg, None).await;
        wait_hook(&mut hook_rx, TestHookEvent::SubAck).await;

        // 1. Valid requester response_topic, no correlation_data -> two user properties.
        client
            .publish(
                "sensors/dev1/readings",
                br#"{"id":1}"#,
                Some(PublishProperties {
                    response_topic: Some("custom/reply".into()),
                    ..Default::default()
                }),
            )
            .await;
        let resp = client.recv().await;
        assert_eq!(std::str::from_utf8(&resp.topic).unwrap(), "custom/reply");
        assert_eq!(
            serde_json::from_slice::<Value>(&resp.payload).unwrap(),
            json!({"answer": "v2", "id": 1})
        );
        let props = resp.properties.expect("expected user properties");
        assert!(props.correlation_data.is_none());
        assert!(
            props
                .user_properties
                .contains(&("request_topic".into(), "sensors/dev1/readings".into())),
            "{:?}",
            props.user_properties
        );
        assert!(
            props
                .user_properties
                .iter()
                .any(|(k, v)| k == "request_packet_id" && v.parse::<u16>().is_ok_and(|n| n > 0)),
            "{:?}",
            props.user_properties
        );

        // 2. Missing response_topic -> error_topic (status 400) with user properties.
        client
            .publish("sensors/dev2/readings", br#"{"id":2}"#, None)
            .await;
        let err_msg = client.recv().await;
        assert_eq!(std::str::from_utf8(&err_msg.topic).unwrap(), "errors/dev2");
        let err_body: Value = serde_json::from_slice(&err_msg.payload).unwrap();
        assert_eq!(err_body["status"], 400);
        assert!(err_body["error"].as_str().is_some());
        let err_props = err_msg.properties.expect("expected error user properties");
        assert!(
            err_props
                .user_properties
                .contains(&("request_topic".into(), "sensors/dev2/readings".into()))
        );

        // 3. Requester response_topic matching request_topic -> error_topic (loop prevention).
        client
            .publish(
                "sensors/dev3/readings",
                br#"{"id":3}"#,
                Some(PublishProperties {
                    response_topic: Some("sensors/dev3/readings".into()),
                    ..Default::default()
                }),
            )
            .await;
        let loop_err = client.recv().await;
        assert_eq!(std::str::from_utf8(&loop_err.topic).unwrap(), "errors/dev3");
        let loop_body: Value = serde_json::from_slice(&loop_err.payload).unwrap();
        assert_eq!(loop_body["status"], 400);
        assert!(
            loop_body["error"]
                .as_str()
                .is_some_and(|m| m.contains("matches request_topic")),
            "expected loop error message, got {loop_body}"
        );

        // 4. Requester response_topic with wildcard -> error_topic.
        client
            .publish(
                "sensors/dev4/readings",
                br#"{"id":4}"#,
                Some(PublishProperties {
                    response_topic: Some("custom/+/bad".into()),
                    ..Default::default()
                }),
            )
            .await;
        let wc_err = client.recv().await;
        assert_eq!(std::str::from_utf8(&wc_err.topic).unwrap(), "errors/dev4");
        assert_eq!(
            serde_json::from_slice::<Value>(&wc_err.payload).unwrap()["status"],
            400
        );

        stop.send(()).unwrap();
        task.await.unwrap().unwrap();
    }

    /// Test 3: malformed payload -> error topic 400; over `max_body_bytes` -> 413; timeout -> 504.
    #[tokio::test]
    async fn mqtt_malformed_400_oversized_413_and_timeout_504() {
        let port = test_broker::start();
        let store = new_store();
        let pkg = mock_package(&store, MOCK, "v3").await;
        let opts = ServeOptions {
            max_body_bytes: 64,
            timeout: Duration::from_millis(120),
            ..ServeOptions::default()
        };
        let srv = Server::load(store.as_ref(), &pkg, &predictors(), opts)
            .await
            .unwrap();

        let mut client = TestClient::connect(port, "t3-cli", &["predictions/#"]).await;
        let (stop, task, mut hook_rx) = start_server(srv, base_cfg(port, "t3-srv"), None).await;
        wait_hook(&mut hook_rx, TestHookEvent::SubAck).await;

        // Malformed JSON -> 400 on default `{response_topic}/error`.
        client
            .publish("sensors/a/readings", b"not json".to_vec(), None)
            .await;
        let r400 = client.recv().await;
        assert_eq!(
            std::str::from_utf8(&r400.topic).unwrap(),
            "predictions/a/error"
        );
        let b400: Value = serde_json::from_slice(&r400.payload).unwrap();
        assert_eq!(b400["status"], 400);

        // Over max_body_bytes (64), well within packet limit -> 413.
        let big = format!(r#"{{"pad":"{}"}}"#, "x".repeat(120));
        client
            .publish("sensors/a/readings", big.into_bytes(), None)
            .await;
        let r413 = client.recv().await;
        assert_eq!(
            std::str::from_utf8(&r413.topic).unwrap(),
            "predictions/a/error"
        );
        let b413: Value = serde_json::from_slice(&r413.payload).unwrap();
        assert_eq!(b413["status"], 413);

        // Request exceeding guard timeout -> 504.
        client
            .publish("sensors/a/readings", br#"{"sleep_ms":300}"#, None)
            .await;
        let r504 = client.recv().await;
        assert_eq!(
            std::str::from_utf8(&r504.topic).unwrap(),
            "predictions/a/error"
        );
        let b504: Value = serde_json::from_slice(&r504.payload).unwrap();
        assert_eq!(b504["status"], 504);

        stop.send(()).unwrap();
        task.await.unwrap().unwrap();
    }

    /// Test 4: server killed (task aborted) after the prediction and before the ack -> a new
    /// server with the same client_id gets the request again.
    #[tokio::test]
    async fn mqtt_killed_before_ack_redelivers_to_new_server() {
        let port = test_broker::start();
        let store = new_store();
        let pkg = mock_package(&store, MOCK, "v4").await;
        let (gated, started, _release, _) = gated_predictors();

        let opts = ServeOptions {
            max_concurrency: 2,
            ..ServeOptions::default()
        };
        let srv1 = Server::load(store.as_ref(), &pkg, &gated, opts.clone())
            .await
            .unwrap();
        let mut client = TestClient::connect(port, "t4-cli", &["predictions/#"]).await;
        let (_stop1, task1, mut hook1) = start_server(srv1, base_cfg(port, "t4-srv"), None).await;
        wait_hook(&mut hook1, TestHookEvent::SubAck).await;

        // Request 1 blocks in the predictor; request 2 finishes and publishes its prediction,
        // but its PUBACK is held behind request 1 in the FIFO ack queue.
        client
            .publish("sensors/first/readings", br#"{"gate":true,"id":1}"#, None)
            .await;
        tokio::time::timeout(WAIT, started.notified())
            .await
            .expect("req 1 never started");
        client
            .publish("sensors/second/readings", br#"{"gate":false,"id":2}"#, None)
            .await;

        let resp2 = client.recv().await;
        assert_eq!(
            std::str::from_utf8(&resp2.topic).unwrap(),
            "predictions/second"
        );
        assert_eq!(
            serde_json::from_slice::<Value>(&resp2.payload).unwrap(),
            json!({"answer": "v4", "id": 2})
        );

        // Kill server 1 after prediction 2 was published and before its PUBACK was sent.
        task1.abort();
        let _ = task1.await;

        // Start a fresh server with the same client_id: rumqttd redelivers both unacked requests.
        let srv2 = Server::load(store.as_ref(), &pkg, &predictors(), opts)
            .await
            .unwrap();
        let (stop2, task2, mut hook2) = start_server(srv2, base_cfg(port, "t4-srv"), None).await;
        wait_hook(&mut hook2, TestHookEvent::SubAck).await;

        let mut got_ids = Vec::new();
        for _ in 0..2 {
            let r = client.recv().await;
            let v: Value = serde_json::from_slice(&r.payload).unwrap();
            got_ids.push(v["id"].as_i64().unwrap());
        }
        got_ids.sort_unstable();
        assert_eq!(got_ids, vec![1, 2]);

        stop2.send(()).unwrap();
        task2.await.unwrap().unwrap();
    }

    /// Test 5: slow first + fast second request -> PUBACKs in arrival order, no reconnection.
    #[tokio::test]
    async fn mqtt_fifo_acks_in_arrival_order_without_reconnection() {
        let port = test_broker::start();
        let store = new_store();
        let pkg = mock_package(&store, MOCK, "v5").await;
        let (gated, started, release, _) = gated_predictors();

        let opts = ServeOptions {
            max_concurrency: 4,
            ..ServeOptions::default()
        };
        let srv = Server::load(store.as_ref(), &pkg, &gated, opts)
            .await
            .unwrap();
        let mut client = TestClient::connect(port, "t5-cli", &["predictions/#"]).await;
        let (stop, task, mut hook_rx) = start_server(srv, base_cfg(port, "t5-srv"), None).await;
        let init_events = wait_hook(&mut hook_rx, TestHookEvent::SubAck).await;
        let mut connacks = init_events
            .iter()
            .filter(|e| **e == TestHookEvent::ConnAck)
            .count();
        assert_eq!(connacks, 1);

        // Send slow request 1, wait until it is running, then send fast request 2.
        client
            .publish("sensors/slow/readings", br#"{"gate":true,"id":1}"#, None)
            .await;
        tokio::time::timeout(WAIT, started.notified())
            .await
            .expect("slow request never started");
        client
            .publish("sensors/fast/readings", br#"{"gate":false,"id":2}"#, None)
            .await;

        // Fast request 2 answers first.
        let r2 = client.recv().await;
        assert_eq!(std::str::from_utf8(&r2.topic).unwrap(), "predictions/fast");
        assert_eq!(
            serde_json::from_slice::<Value>(&r2.payload).unwrap()["id"],
            2
        );
        // No PUBACK may have been flushed yet while request 1 is still running.
        assert!(
            hook_rx.try_recv().is_err(),
            "fast request was acked ahead of slow request"
        );

        // Now release slow request 1.
        release.notify_waiters();
        let r1 = client.recv().await;
        assert_eq!(std::str::from_utf8(&r1.topic).unwrap(), "predictions/slow");
        assert_eq!(
            serde_json::from_slice::<Value>(&r1.payload).unwrap()["id"],
            1
        );

        // Collect both flushed PUBACKs and assert strict arrival order (pkid 1 then pkid 2)
        // and zero reconnections.
        let mut flushed = Vec::new();
        tokio::time::timeout(WAIT, async {
            while flushed.len() < 2 {
                match hook_rx.recv().await.unwrap() {
                    TestHookEvent::PubAckFlushed(pkid) => flushed.push(pkid),
                    TestHookEvent::ConnAck => connacks += 1,
                    _ => {}
                }
            }
        })
        .await
        .expect("timed out waiting for both PUBACKs");

        assert_eq!(flushed, vec![1, 2], "PUBACKs were out of arrival order");
        assert_eq!(connacks, 1, "unexpected reconnection occurred");

        stop.send(()).unwrap();
        task.await.unwrap().unwrap();
    }

    /// Test 6: reconnection after the broker drops the connection -> served again, no stale ack,
    /// and tasks waiting for a permit are cancelled on drop.
    #[tokio::test]
    async fn mqtt_reconnects_after_drop_serves_again_with_no_stale_ack() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let store = new_store();
        let pkg = mock_package(&store, MOCK, "v6").await;
        let (gated, started, release, calls) = gated_predictors();

        let opts = ServeOptions {
            max_concurrency: 1,
            ..ServeOptions::default()
        };
        let srv = Server::load(store.as_ref(), &pkg, &gated, opts)
            .await
            .unwrap();

        let started_broker = Arc::clone(&started);
        let release_broker = Arc::clone(&release);
        let broker = tokio::spawn(async move {
            // Connection 1: deliver pkid 7 (gated, acquires the only permit) and pkid 8
            // (waits for permit), then drop the TCP connection abruptly.
            let (s1, _) = listener.accept().await.unwrap();
            let mut c1 = FakeBrokerConn::new(s1);
            c1.accept_connect(false, None).await;
            c1.accept_subscribe(SubscribeReasonCode::Success(QoS::AtLeastOnce))
                .await;
            c1.send_request(7, "sensors/a/readings", br#"{"gate":true,"id":7}"#, None)
                .await;
            tokio::time::timeout(WAIT, started_broker.notified())
                .await
                .unwrap();
            c1.send_request(8, "sensors/b/readings", br#"{"gate":false,"id":8}"#, None)
                .await;
            // Drop connection 1 while pkid 7 is in flight and pkid 8 waits for permit.
            drop(c1);

            // Connection 2: accept reconnect (at this point the server has processed the drop,
            // bumped generation, cleared ack_queue, and cancelled pkid 8's permit wait).
            let (s2, _) = listener.accept().await.unwrap();
            release_broker.notify_waiters();
            let mut c2 = FakeBrokerConn::new(s2);
            c2.accept_connect(true, None).await;

            // Server re-subscribes and may also publish the response for pkid 7.
            let mut got_sub = false;
            let mut got_req3_resp = false;
            let mut got_req3_ack = false;
            while !(got_sub && got_req3_resp && got_req3_ack) {
                let pkt = c2.read_packet().await.expect("connection 2 closed early");
                match pkt {
                    Packet::Subscribe(sub) => {
                        c2.write_packet(Packet::SubAck(SubAck {
                            pkid: sub.pkid,
                            return_codes: vec![SubscribeReasonCode::Success(QoS::AtLeastOnce)],
                            properties: None,
                        }))
                        .await;
                        if !got_sub {
                            got_sub = true;
                            c2.send_request(
                                1,
                                "sensors/c/readings",
                                br#"{"gate":false,"id":3}"#,
                                None,
                            )
                            .await;
                        }
                    }
                    Packet::Publish(p) => {
                        c2.send_puback(p.pkid, PubAckReason::Success).await;
                        if std::str::from_utf8(&p.topic).unwrap() == "predictions/c" {
                            let body: Value = serde_json::from_slice(&p.payload).unwrap();
                            assert_eq!(body, json!({"answer": "v6", "id": 3}));
                            got_req3_resp = true;
                        }
                    }
                    Packet::PubAck(ack) => {
                        assert_ne!(ack.pkid, 7, "stale PUBACK(7) leaked across reconnect");
                        assert_ne!(ack.pkid, 8, "stale PUBACK(8) leaked across reconnect");
                        assert_eq!(ack.pkid, 1);
                        got_req3_ack = true;
                    }
                    Packet::PingReq => {
                        c2.write_packet(Packet::PingResp).await;
                    }
                    _ => {}
                }
            }
            c2
        });

        let (stop, task, _) = start_server(srv, base_cfg(port, "t6-srv"), None).await;
        let mut c2 = broker.await.unwrap();
        // pkid 8 was cancelled while waiting for permit, so predictor ran only for pkid 7 and pkid 1.
        assert_eq!(calls.load(AtomicOrdering::SeqCst), 2);

        stop.send(()).unwrap();
        let disc = c2.read_packet().await;
        assert!(matches!(disc, Some(Packet::Disconnect(_))), "{disc:?}");
        task.await.unwrap().unwrap();
    }

    /// Test 7: graceful shutdown finishes and acks a running request while a later request stays
    /// unacknowledged on the broker for the next server.
    #[tokio::test]
    async fn mqtt_graceful_shutdown_finishes_running_and_leaves_later_unacked() {
        let port = test_broker::start();
        let store = new_store();
        let pkg = mock_package(&store, MOCK, "v7").await;
        let (gated, started, release, _) = gated_predictors();

        let srv1 = Server::load(store.as_ref(), &pkg, &gated, ServeOptions::default())
            .await
            .unwrap();
        let mut client = TestClient::connect(port, "t7-cli", &["predictions/#"]).await;
        let (stop1, task1, mut hook1) = start_server(srv1, base_cfg(port, "t7-srv"), None).await;
        wait_hook(&mut hook1, TestHookEvent::SubAck).await;

        // Start running request 1, wait until it is in the predictor, then trigger shutdown.
        client
            .publish("sensors/running/readings", br#"{"gate":true,"id":1}"#, None)
            .await;
        tokio::time::timeout(WAIT, started.notified())
            .await
            .expect("running req never started");
        stop1.send(()).unwrap();

        // Publish a second request while server 1 is shutting down; wait until server 1 ignores it.
        client
            .publish("sensors/later/readings", br#"{"gate":false,"id":2}"#, None)
            .await;
        wait_hook(&mut hook1, TestHookEvent::IgnoredOnShutdown).await;

        // Release request 1: server 1 answers, acks, disconnects and exits cleanly.
        release.notify_waiters();
        let r1 = client.recv().await;
        assert_eq!(
            std::str::from_utf8(&r1.topic).unwrap(),
            "predictions/running"
        );
        assert_eq!(
            serde_json::from_slice::<Value>(&r1.payload).unwrap()["id"],
            1
        );
        task1.await.unwrap().unwrap();
        assert!(
            client.rx.try_recv().is_err(),
            "later request must not be answered during shutdown"
        );

        // Start server 2 with the same client_id: request 2 was kept by the broker and is served now.
        let srv2 = Server::load(store.as_ref(), &pkg, &predictors(), ServeOptions::default())
            .await
            .unwrap();
        let (stop2, task2, mut hook2) = start_server(srv2, base_cfg(port, "t7-srv"), None).await;
        wait_hook(&mut hook2, TestHookEvent::SubAck).await;

        let r2 = client.recv().await;
        assert_eq!(std::str::from_utf8(&r2.topic).unwrap(), "predictions/later");
        assert_eq!(
            serde_json::from_slice::<Value>(&r2.payload).unwrap()["id"],
            2
        );

        stop2.send(()).unwrap();
        task2.await.unwrap().unwrap();
    }

    /// Test 8: every startup validation rule of D6.
    #[test]
    fn mqtt_startup_checks_d6() {
        let secrets = MemorySecretProvider::default();
        let check = |v: Value| prepare(&cfg_json(v), &secrets, 8, 1024);

        // Valid configurations.
        for ok in [
            json!({
                "connection": { "url": "mqtt://127.0.0.1:1883", "client_id": "c1" },
                "request_topic": "sensors/+/readings",
                "response_topic": "predictions/{topic.1}",
                "drift_topic": "monitoring/drift",
                "qos": 1,
            }),
            json!({
                "connection": { "url": "mqtt://127.0.0.1:1883", "client_id": "c1" },
                "request_topic": "$share/workers/sensors/+/readings",
                "response_topic": "predictions/{topic.1}",
                "qos": 0,
            }),
            json!({
                "connection": { "url": "mqtt://127.0.0.1:1883", "client_id": "c1" },
                "request_topic": "sensors/#",
                "response_topic": "out/{topic.0}",
            }),
            json!({
                "connection": { "url": "mqtt://127.0.0.1:1883", "client_id": "c1" },
                "request_topic": "sensors/+/readings",
                "error_topic": "errors/{topic.1}",
            }),
        ] {
            check(ok.clone()).unwrap_or_else(|e| panic!("expected ok for {ok}: {e}"));
        }

        // Invalid configurations: every D6 case must return Error::Config.
        let bad_cases: Vec<(&str, Value)> = vec![
            (
                "invalid connection url",
                json!({
                    "connection": { "url": "http://127.0.0.1:1883", "client_id": "c1" },
                    "request_topic": "sensors/+",
                    "response_topic": "pred/{topic.1}",
                }),
            ),
            (
                "secret ref in connection",
                json!({
                    "connection": { "url": "mqtts://b", "client_id": "c1", "password_secret": "${secret:P}" },
                    "request_topic": "sensors/+",
                    "response_topic": "pred/{topic.1}",
                }),
            ),
            (
                "secret ref in topic",
                json!({
                    "connection": { "url": "mqtt://127.0.0.1", "client_id": "c1" },
                    "request_topic": "sensors/${secret:X}",
                    "response_topic": "pred/a",
                }),
            ),
            (
                "empty request_topic",
                json!({
                    "connection": { "url": "mqtt://127.0.0.1", "client_id": "c1" },
                    "request_topic": "",
                    "response_topic": "pred/a",
                }),
            ),
            (
                "invalid filter # in middle",
                json!({
                    "connection": { "url": "mqtt://127.0.0.1", "client_id": "c1" },
                    "request_topic": "sensors/#/readings",
                    "response_topic": "pred/a",
                }),
            ),
            (
                "invalid filter attached +",
                json!({
                    "connection": { "url": "mqtt://127.0.0.1", "client_id": "c1" },
                    "request_topic": "sensors/a+",
                    "response_topic": "pred/a",
                }),
            ),
            (
                "invalid $share empty group",
                json!({
                    "connection": { "url": "mqtt://127.0.0.1", "client_id": "c1" },
                    "request_topic": "$share//sensors/+",
                    "response_topic": "pred/{topic.1}",
                }),
            ),
            (
                "invalid $share wildcard group",
                json!({
                    "connection": { "url": "mqtt://127.0.0.1", "client_id": "c1" },
                    "request_topic": "$share/+/sensors/+",
                    "response_topic": "pred/{topic.1}",
                }),
            ),
            (
                "invalid $share empty filter",
                json!({
                    "connection": { "url": "mqtt://127.0.0.1", "client_id": "c1" },
                    "request_topic": "$share/g/",
                    "response_topic": "pred/a",
                }),
            ),
            (
                "qos 2 rejected",
                json!({
                    "connection": { "url": "mqtt://127.0.0.1", "client_id": "c1" },
                    "request_topic": "sensors/+",
                    "response_topic": "pred/{topic.1}",
                    "qos": 2,
                }),
            ),
            (
                "placeholder level out of bounds",
                json!({
                    "connection": { "url": "mqtt://127.0.0.1", "client_id": "c1" },
                    "request_topic": "sensors/+/readings",
                    "response_topic": "pred/{topic.3}",
                }),
            ),
            (
                "placeholder past # not guaranteed",
                json!({
                    "connection": { "url": "mqtt://127.0.0.1", "client_id": "c1" },
                    "request_topic": "sensors/#",
                    "response_topic": "pred/{topic.1}",
                }),
            ),
            (
                "$share placeholder counts real filter levels not $share prefix",
                json!({
                    "connection": { "url": "mqtt://127.0.0.1", "client_id": "c1" },
                    "request_topic": "$share/g/sensors/+",
                    "response_topic": "pred/{topic.2}",
                }),
            ),
            (
                "unknown placeholder name",
                json!({
                    "connection": { "url": "mqtt://127.0.0.1", "client_id": "c1" },
                    "request_topic": "sensors/+",
                    "response_topic": "pred/{device}",
                }),
            ),
            (
                "negative placeholder index",
                json!({
                    "connection": { "url": "mqtt://127.0.0.1", "client_id": "c1" },
                    "request_topic": "sensors/+",
                    "response_topic": "pred/{topic.-1}",
                }),
            ),
            (
                "unclosed brace",
                json!({
                    "connection": { "url": "mqtt://127.0.0.1", "client_id": "c1" },
                    "request_topic": "sensors/+",
                    "response_topic": "pred/{topic.1",
                }),
            ),
            (
                "unmatched closing brace",
                json!({
                    "connection": { "url": "mqtt://127.0.0.1", "client_id": "c1" },
                    "request_topic": "sensors/+",
                    "response_topic": "pred/topic.1}",
                }),
            ),
            (
                "wildcard in response_topic",
                json!({
                    "connection": { "url": "mqtt://127.0.0.1", "client_id": "c1" },
                    "request_topic": "sensors/+",
                    "response_topic": "pred/+/out",
                }),
            ),
            (
                "drift_topic with placeholder",
                json!({
                    "connection": { "url": "mqtt://127.0.0.1", "client_id": "c1" },
                    "request_topic": "sensors/+",
                    "response_topic": "pred/{topic.1}",
                    "drift_topic": "drift/{topic.0}",
                }),
            ),
            (
                "drift_topic with wildcard",
                json!({
                    "connection": { "url": "mqtt://127.0.0.1", "client_id": "c1" },
                    "request_topic": "sensors/+",
                    "response_topic": "pred/{topic.1}",
                    "drift_topic": "drift/+",
                }),
            ),
            (
                "error_topic required when response_topic omitted",
                json!({
                    "connection": { "url": "mqtt://127.0.0.1", "client_id": "c1" },
                    "request_topic": "sensors/+",
                }),
            ),
            (
                "response_topic loop with placeholder as wildcard",
                json!({
                    "connection": { "url": "mqtt://127.0.0.1", "client_id": "c1" },
                    "request_topic": "sensors/+/readings",
                    "response_topic": "sensors/{topic.1}/readings",
                }),
            ),
            (
                "response_topic loop under $share filter",
                json!({
                    "connection": { "url": "mqtt://127.0.0.1", "client_id": "c1" },
                    "request_topic": "$share/g/sensors/+/readings",
                    "response_topic": "{topic.0}/{topic.1}/readings",
                }),
            ),
            (
                "defaulted error_topic loop",
                json!({
                    "connection": { "url": "mqtt://127.0.0.1", "client_id": "c1" },
                    "request_topic": "sensors/+/+",
                    "response_topic": "sensors/{topic.1}",
                }),
            ),
            (
                "explicit error_topic loop",
                json!({
                    "connection": { "url": "mqtt://127.0.0.1", "client_id": "c1" },
                    "request_topic": "sensors/#",
                    "response_topic": "out/{topic.0}",
                    "error_topic": "sensors/err",
                }),
            ),
            (
                "drift_topic loop",
                json!({
                    "connection": { "url": "mqtt://127.0.0.1", "client_id": "c1" },
                    "request_topic": "sensors/#",
                    "response_topic": "out/{topic.0}",
                    "drift_topic": "sensors/drift",
                }),
            ),
        ];

        for (label, case) in bad_cases {
            let err = check(case).err().unwrap_or_else(|| {
                panic!("expected Error::Config for `{label}`");
            });
            assert!(
                matches!(err, Error::Config(_)),
                "`{label}`: expected Error::Config, got {err:?}"
            );
        }

        // Missing referenced secret -> Error::Secret.
        let missing_secret = check(json!({
            "connection": {
                "url": "mqtt://127.0.0.1:1883",
                "client_id": "c1",
                "password_secret": "NO_SUCH_SECRET",
            },
            "request_topic": "sensors/+",
            "response_topic": "pred/{topic.1}",
        }));
        assert!(matches!(missing_secret, Err(Error::Secret(_))));
    }

    /// Test 9: drift firing and resolved on `drift_topic`, with no request values in the payload.
    #[tokio::test]
    async fn mqtt_drift_firing_and_resolved_without_request_values() {
        let port = test_broker::start();
        let store = new_store();
        let model = put(
            &store,
            Manifest::new(ArtifactKind::Model, "txt").with_flavor(MOCK),
            PayloadSource::Bytes(b"v9"),
        )
        .await;
        let profile_json = serde_json::to_vec(&json!({
            "schema_version": 1,
            "method": "quantile",
            "window": 10,
            "consecutive": 1,
            "max_out": 0.05,
            "columns": { "x": { "lo": 0.0, "hi": 100.0 } }
        }))
        .unwrap();
        let profile = put(
            &store,
            Manifest::new(ArtifactKind::Blob, "json").with_metadata_entry("role", json!("profile")),
            PayloadSource::Files(BTreeMap::from([(
                RelPath::parse(PROFILE_FILE).unwrap(),
                profile_json.as_slice(),
            )])),
        )
        .await;
        let pkg: ArtifactId = package_with(&store, &model, None, Some(&profile)).await;

        let srv = Server::load(store.as_ref(), &pkg, &predictors(), ServeOptions::default())
            .await
            .unwrap();
        let cfg = cfg_json(json!({
            "connection": { "url": format!("mqtt://127.0.0.1:{port}"), "client_id": "t9-srv" },
            "request_topic": "sensors/+/readings",
            "response_topic": "predictions/{topic.1}",
            "drift_topic": "monitoring/drift",
        }));

        let mut drift_sub = TestClient::connect(port, "t9-drift", &["monitoring/drift"]).await;
        let mut pred_sub = TestClient::connect(port, "t9-pred", &["predictions/#"]).await;
        let (stop, task, mut hook_rx) = start_server(srv, cfg, None).await;
        wait_hook(&mut hook_rx, TestHookEvent::SubAck).await;

        // 10 out-of-range rows trigger "firing".
        let bad_rows = Value::Array(vec![json!({"x": 987_654.25}); 10]);
        pred_sub
            .publish(
                "sensors/a/readings",
                serde_json::to_vec(&bad_rows).unwrap(),
                None,
            )
            .await;
        let _ = pred_sub.recv().await;
        let firing = drift_sub.recv().await;
        assert_eq!(
            std::str::from_utf8(&firing.topic).unwrap(),
            "monitoring/drift"
        );
        let firing_raw = std::str::from_utf8(&firing.payload).unwrap();
        assert!(
            !firing_raw.contains("987654"),
            "request value leaked in drift payload: {firing_raw}"
        );
        let firing_json: Value = serde_json::from_str(firing_raw).unwrap();
        assert_eq!(
            firing_json,
            json!({
                "source": "mallops-serve",
                "status": "firing",
                "package": pkg,
                "column": "x",
                "out": 1.0,
                "consecutive": 1,
            })
        );

        // 10 in-range rows trigger "resolved".
        let good_rows = Value::Array(vec![json!({"x": 42.125}); 10]);
        pred_sub
            .publish(
                "sensors/a/readings",
                serde_json::to_vec(&good_rows).unwrap(),
                None,
            )
            .await;
        let _ = pred_sub.recv().await;
        let resolved = drift_sub.recv().await;
        let resolved_raw = std::str::from_utf8(&resolved.payload).unwrap();
        assert!(
            !resolved_raw.contains("42.125"),
            "request value leaked in drift payload: {resolved_raw}"
        );
        let resolved_json: Value = serde_json::from_str(resolved_raw).unwrap();
        assert_eq!(
            resolved_json,
            json!({
                "source": "mallops-serve",
                "status": "resolved",
                "package": pkg,
                "column": "x",
                "out": 0.0,
                "consecutive": 0,
            })
        );

        stop.send(()).unwrap();
        task.await.unwrap().unwrap();
    }

    /// Test 10a: PUBACK `NotAuthorized` on a configured topic -> `run_mqtt` errors and never acks.
    #[tokio::test]
    async fn mqtt_fake_broker_puback_rejected_on_configured_topic_is_fatal_without_ack() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let store = new_store();
        let pkg = mock_package(&store, MOCK, "v10a").await;
        let srv = Server::load(store.as_ref(), &pkg, &predictors(), ServeOptions::default())
            .await
            .unwrap();

        let broker = tokio::spawn(async move {
            let (s, _) = listener.accept().await.unwrap();
            let mut c = FakeBrokerConn::new(s);
            c.accept_connect(false, None).await;
            c.accept_subscribe(SubscribeReasonCode::Success(QoS::AtLeastOnce))
                .await;
            c.send_request(1, "sensors/a/readings", br#"{"x":1}"#, None)
                .await;

            let Packet::Publish(resp) = c.read_packet().await.unwrap() else {
                panic!("expected response PUBLISH");
            };
            assert_eq!(std::str::from_utf8(&resp.topic).unwrap(), "predictions/a");
            c.send_puback(resp.pkid, PubAckReason::NotAuthorized).await;

            // Server must disconnect/close without sending PUBACK for request pkid 1.
            while let Some(pkt) = c.read_packet().await {
                assert!(
                    !matches!(pkt, Packet::PubAck(_)),
                    "request must stay unacknowledged on configured-topic rejection: {pkt:?}"
                );
            }
        });

        let (_stop, task, _) = start_server(srv, base_cfg(port, "t10a-srv"), None).await;
        let err = tokio::time::timeout(WAIT, task)
            .await
            .expect("run_mqtt timed out on configured-topic rejection")
            .unwrap()
            .unwrap_err();
        assert!(matches!(err, Error::Runtime(_)), "{err:?}");
        broker.await.unwrap();
    }

    /// Test 10b: PUBACK `NotAuthorized` on a requester-chosen topic -> error topic, then ack;
    /// also verifies `NoMatchingSubscribers` is treated as success.
    #[tokio::test]
    async fn mqtt_fake_broker_puback_rejected_on_requester_topic_falls_back_to_error_topic() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let store = new_store();
        let pkg = mock_package(&store, MOCK, "v10b").await;
        let srv = Server::load(store.as_ref(), &pkg, &predictors(), ServeOptions::default())
            .await
            .unwrap();
        let cfg = cfg_json(json!({
            "connection": { "url": format!("mqtt://127.0.0.1:{port}"), "client_id": "t10b-srv" },
            "request_topic": "sensors/+/readings",
            "error_topic": "errors/{topic.1}",
        }));

        let broker = tokio::spawn(async move {
            let (s, _) = listener.accept().await.unwrap();
            let mut c = FakeBrokerConn::new(s);
            c.accept_connect(false, None).await;
            c.accept_subscribe(SubscribeReasonCode::Success(QoS::AtLeastOnce))
                .await;
            c.send_request(
                1,
                "sensors/a/readings",
                br#"{"x":1}"#,
                Some(PublishProperties {
                    response_topic: Some("forbidden/reply".into()),
                    ..Default::default()
                }),
            )
            .await;

            let Packet::Publish(first) = c.read_packet().await.unwrap() else {
                panic!("expected response PUBLISH");
            };
            assert_eq!(
                std::str::from_utf8(&first.topic).unwrap(),
                "forbidden/reply"
            );
            c.send_puback(first.pkid, PubAckReason::NotAuthorized).await;

            // Server falls back to error_topic; reply NoMatchingSubscribers (success per D5).
            let Packet::Publish(err_pub) = c.read_packet().await.unwrap() else {
                panic!("expected error PUBLISH");
            };
            assert_eq!(std::str::from_utf8(&err_pub.topic).unwrap(), "errors/a");
            let err_json: Value = serde_json::from_slice(&err_pub.payload).unwrap();
            assert_eq!(err_json["status"], 400);
            c.send_puback(err_pub.pkid, PubAckReason::NoMatchingSubscribers)
                .await;

            let Packet::PubAck(ack) = c.read_packet().await.unwrap() else {
                panic!("expected request PUBACK");
            };
            assert_eq!(ack.pkid, 1);
            c
        });

        let (stop, task, _) = start_server(srv, cfg, None).await;
        let mut c = broker.await.unwrap();
        stop.send(()).unwrap();
        let _ = c.read_packet().await;
        task.await.unwrap().unwrap();
    }

    /// Test 10c: CONNACK `max_packet_size` small -> small 500 error on error_topic instead of a
    /// reconnect loop, then ack.
    #[tokio::test]
    async fn mqtt_fake_broker_small_max_packet_size_sends_500_error_without_loop() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let store = new_store();
        let big_answer = "A".repeat(400);
        let pkg = mock_package(&store, MOCK, &big_answer).await;
        let srv = Server::load(store.as_ref(), &pkg, &predictors(), ServeOptions::default())
            .await
            .unwrap();

        let broker = tokio::spawn(async move {
            let (s, _) = listener.accept().await.unwrap();
            let mut c = FakeBrokerConn::new(s);
            // Broker allows 160 bytes max: too small for the 400-byte prediction, plenty for error.
            c.accept_connect(false, Some(160)).await;
            c.accept_subscribe(SubscribeReasonCode::Success(QoS::AtLeastOnce))
                .await;
            c.send_request(1, "sensors/a/readings", br#"{"x":1}"#, None)
                .await;

            // Server must send small error 500 directly to error_topic (never attempt big response).
            let Packet::Publish(err_pub) = c.read_packet().await.unwrap() else {
                panic!("expected error PUBLISH");
            };
            assert_eq!(
                std::str::from_utf8(&err_pub.topic).unwrap(),
                "predictions/a/error"
            );
            assert!(err_pub.size() <= 160, "error packet exceeded limit");
            let err_json: Value = serde_json::from_slice(&err_pub.payload).unwrap();
            assert_eq!(err_json["status"], 500);
            c.send_puback(err_pub.pkid, PubAckReason::Success).await;

            let Packet::PubAck(ack) = c.read_packet().await.unwrap() else {
                panic!("expected request PUBACK");
            };
            assert_eq!(ack.pkid, 1);
            c
        });

        let (stop, task, _) = start_server(srv, base_cfg(port, "t10c-srv"), None).await;
        let mut c = broker.await.unwrap();
        stop.send(()).unwrap();
        let _ = c.read_packet().await;
        task.await.unwrap().unwrap();
    }

    /// Test 10d: `session_present: false` after a drop -> response is published again.
    #[tokio::test]
    async fn mqtt_fake_broker_session_present_false_republishes_response() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let store = new_store();
        let pkg = mock_package(&store, MOCK, "v10d").await;
        let srv = Server::load(store.as_ref(), &pkg, &predictors(), ServeOptions::default())
            .await
            .unwrap();

        let broker = tokio::spawn(async move {
            // Connection 1: receive first response, drop TCP before sending PUBACK.
            let (s1, _) = listener.accept().await.unwrap();
            let mut c1 = FakeBrokerConn::new(s1);
            c1.accept_connect(false, None).await;
            c1.accept_subscribe(SubscribeReasonCode::Success(QoS::AtLeastOnce))
                .await;
            c1.send_request(1, "sensors/a/readings", br#"{"id":10}"#, None)
                .await;

            let Packet::Publish(resp1) = c1.read_packet().await.unwrap() else {
                panic!("expected response PUBLISH #1");
            };
            assert_eq!(std::str::from_utf8(&resp1.topic).unwrap(), "predictions/a");
            drop(c1);

            // Connection 2: CONNACK with session_present = false (rumqttc fails pending notice
            // with SessionReset); server must republish the response.
            let (s2, _) = listener.accept().await.unwrap();
            let mut c2 = FakeBrokerConn::new(s2);
            c2.accept_connect(false, None).await;

            loop {
                match c2.read_packet().await.expect("connection 2 closed early") {
                    Packet::Subscribe(sub) => {
                        c2.write_packet(Packet::SubAck(SubAck {
                            pkid: sub.pkid,
                            return_codes: vec![SubscribeReasonCode::Success(QoS::AtLeastOnce)],
                            properties: None,
                        }))
                        .await;
                    }
                    Packet::Publish(resp2) => {
                        assert_eq!(std::str::from_utf8(&resp2.topic).unwrap(), "predictions/a");
                        assert_eq!(
                            serde_json::from_slice::<Value>(&resp2.payload).unwrap(),
                            json!({"answer": "v10d", "id": 10})
                        );
                        c2.send_puback(resp2.pkid, PubAckReason::Success).await;
                        break;
                    }
                    Packet::PubAck(ack) => {
                        panic!("unexpected stale PUBACK after session_present=false: {ack:?}");
                    }
                    _ => {}
                }
            }
            c2
        });

        let (stop, task, _) = start_server(srv, base_cfg(port, "t10d-srv"), None).await;
        let mut c2 = broker.await.unwrap();
        stop.send(()).unwrap();
        let _ = c2.read_packet().await;
        task.await.unwrap().unwrap();
    }

    /// Test 10e: first connection refused -> `run_mqtt` returns `Error::Runtime` immediately;
    /// also verifies rejected SUBACK and 5 consecutive drops while in flight are fatal.
    #[tokio::test]
    async fn mqtt_first_connection_refused_rejected_suback_and_five_drops() {
        let store = new_store();
        let pkg = mock_package(&store, MOCK, "v10e").await;

        // 1. First connection refused (bind & drop a port).
        let closed = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let closed_port = closed.local_addr().unwrap().port();
        drop(closed);

        let srv = Server::load(store.as_ref(), &pkg, &predictors(), ServeOptions::default())
            .await
            .unwrap();
        let (_stop, task, _) = start_server(srv, base_cfg(closed_port, "t10e-refused"), None).await;
        let err = tokio::time::timeout(WAIT, task)
            .await
            .expect("first connect refusal must not retry")
            .unwrap()
            .unwrap_err();
        assert!(matches!(err, Error::Runtime(_)), "{err:?}");

        // 2. Rejected SUBACK -> fatal Error::Runtime.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let broker = tokio::spawn(async move {
            let (s, _) = listener.accept().await.unwrap();
            let mut c = FakeBrokerConn::new(s);
            c.accept_connect(false, None).await;
            c.accept_subscribe(SubscribeReasonCode::NotAuthorized).await;
            let _ = c.read_packet().await;
        });
        let srv = Server::load(store.as_ref(), &pkg, &predictors(), ServeOptions::default())
            .await
            .unwrap();
        let (_stop, task, _) = start_server(srv, base_cfg(port, "t10e-suback"), None).await;
        let err = tokio::time::timeout(WAIT, task)
            .await
            .unwrap()
            .unwrap()
            .unwrap_err();
        assert!(matches!(err, Error::Runtime(_)), "{err:?}");
        broker.await.unwrap();

        // 3. 5 consecutive drops while a request is in flight -> fatal Error::Runtime.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let broker = tokio::spawn(async move {
            // First connection delivers a request, receives the response, and drops without PUBACK.
            let (s1, _) = listener.accept().await.unwrap();
            let mut c1 = FakeBrokerConn::new(s1);
            c1.accept_connect(false, None).await;
            c1.accept_subscribe(SubscribeReasonCode::Success(QoS::AtLeastOnce))
                .await;
            c1.send_request(1, "sensors/a/readings", br#"{"x":1}"#, None)
                .await;
            let _ = c1.read_packet().await;
            drop(c1);

            // Drop the next 4 reconnections immediately after CONNACK (5 drops total in flight).
            for _ in 0..4 {
                let (s, _) = listener.accept().await.unwrap();
                let mut c = FakeBrokerConn::new(s);
                c.accept_connect(true, None).await;
                let _ = c.read_packet().await;
                drop(c);
            }
        });
        let srv = Server::load(store.as_ref(), &pkg, &predictors(), ServeOptions::default())
            .await
            .unwrap();
        let (_stop, task, _) = start_server(srv, base_cfg(port, "t10e-5drops"), None).await;
        let err = tokio::time::timeout(WAIT, task)
            .await
            .unwrap()
            .unwrap()
            .unwrap_err();
        assert!(
            matches!(err, Error::Runtime(ref m) if m.contains("5 consecutive")),
            "{err:?}"
        );
        broker.await.unwrap();
    }

    /// Test 11: server does not subscribe until the package is loaded (`Shared.loaded`).
    #[tokio::test]
    async fn mqtt_does_not_subscribe_before_package_is_loaded() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let store = new_store();
        let pkg = mock_package(&store, MOCK, "v11").await;

        let srv = Server::new(ServeOptions::default()).unwrap();
        let handle = srv.handle();

        let (connack_done_tx, connack_done_rx) = oneshot::channel::<()>();
        let (allow_swap_tx, allow_swap_rx) = oneshot::channel::<()>();
        let broker = tokio::spawn(async move {
            let (s, _) = listener.accept().await.unwrap();
            let mut c = FakeBrokerConn::new(s);
            c.accept_connect(false, None).await;
            let _ = connack_done_tx.send(());

            // Must NOT receive SUBSCRIBE before swap happens.
            let mut tmp = [0u8; 16];
            let premature =
                tokio::time::timeout(Duration::from_millis(120), c.stream.read(&mut tmp)).await;
            assert!(
                premature.is_err(),
                "server sent a packet before package was loaded: {premature:?}"
            );
            let _ = allow_swap_tx.send(());

            // After swap, server immediately subscribes with QoS 1 + OnNewSubscribe.
            let sub = c
                .accept_subscribe(SubscribeReasonCode::Success(QoS::AtLeastOnce))
                .await;
            assert_eq!(sub.filters.len(), 1);
            assert_eq!(sub.filters[0].path, "sensors/+/readings");
            assert_eq!(sub.filters[0].qos, QoS::AtLeastOnce);
            assert_eq!(
                sub.filters[0].retain_forward_rule,
                RetainForwardRule::OnNewSubscribe
            );
            c
        });

        let (stop, task, mut hook_rx) = start_server(srv, base_cfg(port, "t11-srv"), None).await;
        connack_done_rx.await.unwrap();
        wait_hook(&mut hook_rx, TestHookEvent::ConnAck).await;
        allow_swap_rx.await.unwrap();

        // Now load the package: subscription must follow immediately.
        assert!(
            handle
                .swap(store.as_ref(), &pkg, &predictors())
                .await
                .unwrap()
        );
        wait_hook(&mut hook_rx, TestHookEvent::SubAck).await;

        let mut c = broker.await.unwrap();
        stop.send(()).unwrap();
        let _ = c.read_packet().await;
        task.await.unwrap().unwrap();
    }

    /// Addendum: after `request_topic` changes on a persistent session, messages from the old
    /// subscription are not served, are acked in FIFO order, and log a WARN with the count only.
    #[tokio::test]
    async fn mqtt_unmatched_topic_from_old_subscription_acked_in_fifo_and_warns_count_only() {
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

        let port = test_broker::start();
        let store = new_store();
        let pkg = mock_package(&store, MOCK, "v12").await;

        // First server subscribes to `old/+/readings` with a persistent session and shuts down.
        let mut old_cfg = base_cfg(port, "t12-srv");
        old_cfg.request_topic = "old/+/readings".into();
        let srv1 = Server::load(store.as_ref(), &pkg, &predictors(), ServeOptions::default())
            .await
            .unwrap();
        let (stop1, task1, mut hook1) = start_server(srv1, old_cfg, None).await;
        wait_hook(&mut hook1, TestHookEvent::SubAck).await;
        stop1.send(()).unwrap();
        task1.await.unwrap().unwrap();

        // Second server reuses the same client_id with the new `request_topic` (`sensors/+/readings`).
        let (gated, started, release, calls) = gated_predictors();
        let opts = ServeOptions {
            max_concurrency: 4,
            ..ServeOptions::default()
        };
        let srv2 = Server::load(store.as_ref(), &pkg, &gated, opts)
            .await
            .unwrap();
        let mut client = TestClient::connect(port, "t12-cli", &["predictions/#"]).await;
        let (stop2, task2, mut hook2) = start_server(srv2, base_cfg(port, "t12-srv"), None).await;
        let init = wait_hook(&mut hook2, TestHookEvent::SubAck).await;
        let mut connacks = init
            .iter()
            .filter(|e| **e == TestHookEvent::ConnAck)
            .count();
        assert_eq!(connacks, 1);

        let logs: Arc<Mutex<Vec<u8>>> = Arc::new(Mutex::new(Vec::new()));
        let writer = Arc::clone(&logs);
        let sub = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_max_level(tracing::Level::WARN)
            .with_writer(move || SharedBuf(Arc::clone(&writer)))
            .finish();
        let _guard = tracing::subscriber::set_default(sub);

        // 1. Slow matching request (pkid 1), 2. Unmatched old-subscription message (pkid 2),
        // 3. Fast matching request (pkid 3).
        client
            .publish("sensors/slow/readings", br#"{"gate":true,"id":1}"#, None)
            .await;
        tokio::time::timeout(WAIT, started.notified())
            .await
            .expect("slow request never started");
        client
            .publish(
                "old/secret-device/readings",
                br#"{"secret_payload":42}"#,
                None,
            )
            .await;
        client
            .publish("sensors/fast/readings", br#"{"gate":false,"id":3}"#, None)
            .await;

        // Fast request 3 answers first, but no PUBACK (neither 2 nor 3) may overtake slow request 1.
        let r3 = client.recv().await;
        assert_eq!(std::str::from_utf8(&r3.topic).unwrap(), "predictions/fast");
        assert_eq!(
            serde_json::from_slice::<Value>(&r3.payload).unwrap()["id"],
            3
        );
        assert!(
            hook2.try_recv().is_err(),
            "unmatched or fast message was acked ahead of slow request 1"
        );

        // Release request 1 -> response 1 arrives and PUBACKs flush in strict FIFO order [1, 2, 3].
        release.notify_waiters();
        let r1 = client.recv().await;
        assert_eq!(std::str::from_utf8(&r1.topic).unwrap(), "predictions/slow");
        assert_eq!(
            serde_json::from_slice::<Value>(&r1.payload).unwrap()["id"],
            1
        );

        let mut flushed = Vec::new();
        tokio::time::timeout(WAIT, async {
            while flushed.len() < 3 {
                match hook2.recv().await.unwrap() {
                    TestHookEvent::PubAckFlushed(pkid) => flushed.push(pkid),
                    TestHookEvent::ConnAck => connacks += 1,
                    _ => {}
                }
            }
        })
        .await
        .expect("timed out waiting for all 3 PUBACKs");

        assert_eq!(flushed, vec![1, 2, 3]);
        assert_eq!(connacks, 1, "unexpected reconnection");
        assert_eq!(calls.load(AtomicOrdering::SeqCst), 2);
        assert!(
            client.rx.try_recv().is_err(),
            "unmatched message must not publish any response or error"
        );

        stop2.send(()).unwrap();
        task2.await.unwrap().unwrap();
        drop(_guard);

        let text = String::from_utf8(logs.lock().unwrap().clone()).unwrap();
        assert!(
            text.contains("WARN") && text.contains("unmatched=1"),
            "expected WARN with unmatched=1, got:\n{text}"
        );
        assert!(
            !text.contains("old/secret-device/readings") && !text.contains("secret_payload"),
            "topic or payload leaked in unmatched warning:\n{text}"
        );
    }

    /// B1: a flood of 128 QoS 0 requests plus a QoS 1 request must not stall the server.
    #[tokio::test]
    async fn mqtt_b1_qos0_flood_plus_qos1_does_not_stall_server() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let store = new_store();
        let pkg = mock_package(&store, MOCK, "b1").await;
        let (gated, started, release, _) = gated_predictors();

        let opts = ServeOptions {
            max_concurrency: 1,
            ..ServeOptions::default()
        };
        let srv = Server::load(store.as_ref(), &pkg, &gated, opts)
            .await
            .unwrap();

        let started_b = Arc::clone(&started);
        let release_b = Arc::clone(&release);
        let broker = tokio::spawn(async move {
            let (s, _) = listener.accept().await.unwrap();
            let mut c = FakeBrokerConn::new(s);
            c.accept_connect(false, None).await;
            c.accept_subscribe(SubscribeReasonCode::Success(QoS::AtLeastOnce))
                .await;

            // Fill all 128 in-flight slots with QoS 0 (first holds the single permit).
            {
                let mut n = pin!(started_b.notified());
                n.as_mut().enable();
                c.send_qos0_request("sensors/a/readings", br#"{"gate":true,"id":0}"#, None)
                    .await;
                tokio::time::timeout(WAIT, n).await.unwrap();
            }
            for i in 1..128u32 {
                let body = format!(r#"{{"gate":false,"id":{i}}}"#);
                c.send_qos0_request("sensors/a/readings", body.as_bytes(), None)
                    .await;
            }
            // Send a QoS 1 request while in_flight_requests == 128.
            c.send_request(
                1,
                "sensors/q1/readings",
                br#"{"gate":false,"id":128}"#,
                None,
            )
            .await;
            tokio::time::sleep(Duration::from_millis(80)).await;
            release_b.notify_waiters();

            let mut qos0_resps = 0usize;
            let mut got_q1_resp = false;
            let mut got_q1_ack = false;
            while qos0_resps < 128 {
                match c.read_packet().await.expect("broker read closed") {
                    Packet::Publish(p) => {
                        c.send_puback(p.pkid, PubAckReason::Success).await;
                        match std::str::from_utf8(&p.topic).unwrap() {
                            "predictions/a" => qos0_resps += 1,
                            "predictions/q1" => got_q1_resp = true,
                            other => panic!("unexpected topic {other}"),
                        }
                    }
                    Packet::PubAck(ack) => {
                        assert_eq!(ack.pkid, 1);
                        got_q1_ack = true;
                    }
                    Packet::PingReq => c.write_packet(Packet::PingResp).await,
                    _ => {}
                }
            }

            // Now send a brand-new QoS 1 request: server must still answer and ack it.
            c.send_request(
                2,
                "sensors/after/readings",
                br#"{"gate":false,"id":999}"#,
                None,
            )
            .await;
            let mut got_after_resp = false;
            let mut got_after_ack = false;
            while !(got_q1_resp && got_q1_ack && got_after_resp && got_after_ack) {
                match c.read_packet().await.expect("broker read closed") {
                    Packet::Publish(p) => {
                        c.send_puback(p.pkid, PubAckReason::Success).await;
                        match std::str::from_utf8(&p.topic).unwrap() {
                            "predictions/q1" => got_q1_resp = true,
                            "predictions/after" => {
                                assert_eq!(
                                    serde_json::from_slice::<Value>(&p.payload).unwrap()["id"],
                                    999
                                );
                                got_after_resp = true;
                            }
                            other => panic!("unexpected topic {other}"),
                        }
                    }
                    Packet::PubAck(ack) => match ack.pkid {
                        1 => got_q1_ack = true,
                        2 => got_after_ack = true,
                        other => panic!("unexpected puback {other}"),
                    },
                    Packet::PingReq => c.write_packet(Packet::PingResp).await,
                    _ => {}
                }
            }
            c
        });

        let (stop, task, _) = start_server(srv, base_cfg(port, "b1-srv"), None).await;
        let mut c = broker.await.unwrap();
        stop.send(()).unwrap();
        let _ = c.read_packet().await;
        task.await.unwrap().unwrap();
    }

    /// B2a: empty requester MQTT 5 response_topic goes to `error_topic` and a second server with
    /// the same `client_id` survives cleanly on rumqttd.
    #[tokio::test]
    async fn mqtt_b2_empty_requester_topic_routes_to_error_and_second_server_survives() {
        let port = test_broker::start();
        let store = new_store();
        let pkg = mock_package(&store, MOCK, "b2a").await;
        let cfg = cfg_json(json!({
            "connection": { "url": format!("mqtt://127.0.0.1:{port}"), "client_id": "b2a-srv" },
            "request_topic": "sensors/+/readings",
            "error_topic": "errors/{topic.1}",
        }));

        let mut client = TestClient::connect(port, "b2a-cli", &["custom/#", "errors/#"]).await;
        let srv1 = Server::load(store.as_ref(), &pkg, &predictors(), ServeOptions::default())
            .await
            .unwrap();
        let (stop1, task1, mut hook1) = start_server(srv1, cfg.clone(), None).await;
        wait_hook(&mut hook1, TestHookEvent::SubAck).await;

        client
            .publish(
                "sensors/dev1/readings",
                br#"{"id":1}"#,
                Some(PublishProperties {
                    response_topic: Some(String::new()),
                    ..Default::default()
                }),
            )
            .await;
        let err_msg = client.recv().await;
        assert_eq!(std::str::from_utf8(&err_msg.topic).unwrap(), "errors/dev1");
        assert_eq!(
            serde_json::from_slice::<Value>(&err_msg.payload).unwrap()["status"],
            400
        );
        wait_hook(&mut hook1, TestHookEvent::PubAckFlushed(1)).await;

        stop1.send(()).unwrap();
        task1.await.unwrap().unwrap();

        // Second server with the same client_id starts cleanly and serves new requests.
        let srv2 = Server::load(store.as_ref(), &pkg, &predictors(), ServeOptions::default())
            .await
            .unwrap();
        let (stop2, task2, mut hook2) = start_server(srv2, cfg, None).await;
        wait_hook(&mut hook2, TestHookEvent::SubAck).await;

        client
            .publish(
                "sensors/dev2/readings",
                br#"{"id":2}"#,
                Some(PublishProperties {
                    response_topic: Some("custom/reply".into()),
                    ..Default::default()
                }),
            )
            .await;
        let resp = client.recv().await;
        assert_eq!(std::str::from_utf8(&resp.topic).unwrap(), "custom/reply");
        assert_eq!(
            serde_json::from_slice::<Value>(&resp.payload).unwrap()["id"],
            2
        );

        stop2.send(()).unwrap();
        task2.await.unwrap().unwrap();
    }

    /// B2b: empty rendered `response_topic`, empty rendered `error_topic`, and over-long (>65535)
    /// rendered `error_topic` warn without topic, ack, count as errors in metrics, and keep going.
    #[tokio::test]
    async fn mqtt_b2_empty_level_and_overlong_topic_do_not_crash() {
        struct LogBuf(Arc<Mutex<Vec<u8>>>);
        impl std::io::Write for LogBuf {
            fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(buf);
                Ok(buf.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }

        let store = new_store();
        let pkg = mock_package(&store, MOCK, "b2b").await;

        // 1. response_topic: "{topic.1}" with sensors//readings -> error_topic ("/error") + ack.
        {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            let cfg = cfg_json(json!({
                "connection": { "url": format!("mqtt://127.0.0.1:{port}"), "client_id": "b2b-1" },
                "request_topic": "sensors/+/readings",
                "response_topic": "{topic.1}",
                "error_topic": "errors/out",
            }));
            let srv = Server::load(store.as_ref(), &pkg, &predictors(), ServeOptions::default())
                .await
                .unwrap();
            let broker = tokio::spawn(async move {
                let (s, _) = listener.accept().await.unwrap();
                let mut c = FakeBrokerConn::new(s);
                c.accept_connect(false, None).await;
                c.accept_subscribe(SubscribeReasonCode::Success(QoS::AtLeastOnce))
                    .await;
                c.send_request(1, "sensors//readings", br#"{"id":1}"#, None)
                    .await;

                let Packet::Publish(err_pub) = c.read_packet().await.unwrap() else {
                    panic!("expected error PUBLISH");
                };
                assert_eq!(std::str::from_utf8(&err_pub.topic).unwrap(), "errors/out");
                assert_eq!(
                    serde_json::from_slice::<Value>(&err_pub.payload).unwrap()["status"],
                    400
                );
                c.send_puback(err_pub.pkid, PubAckReason::Success).await;
                let Packet::PubAck(ack) = c.read_packet().await.unwrap() else {
                    panic!("expected PUBACK(1)");
                };
                assert_eq!(ack.pkid, 1);
                c
            });
            let (stop, task, _) = start_server(srv, cfg, None).await;
            let mut c = broker.await.unwrap();
            stop.send(()).unwrap();
            let _ = c.read_packet().await;
            task.await.unwrap().unwrap();
        }

        // 2. error_topic: "{topic.1}" with sensors//readings + bad payload -> warn without topic,
        //    ack, counted as error in metrics, follow-up request succeeds.
        {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            let metrics_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let metrics_addr = metrics_listener.local_addr().unwrap();
            let cfg = cfg_json(json!({
                "connection": { "url": format!("mqtt://127.0.0.1:{port}"), "client_id": "b2b-2" },
                "request_topic": "sensors/+/readings",
                "response_topic": "predictions/ok",
                "error_topic": "{topic.1}",
            }));
            let srv = Server::load(store.as_ref(), &pkg, &predictors(), ServeOptions::default())
                .await
                .unwrap();

            let logs: Arc<Mutex<Vec<u8>>> = Arc::new(Mutex::new(Vec::new()));
            let writer = Arc::clone(&logs);
            let sub = tracing_subscriber::fmt()
                .with_ansi(false)
                .with_max_level(tracing::Level::WARN)
                .with_writer(move || LogBuf(Arc::clone(&writer)))
                .finish();
            let _guard = tracing::subscriber::set_default(sub);

            let broker = tokio::spawn(async move {
                let (s, _) = listener.accept().await.unwrap();
                let mut c = FakeBrokerConn::new(s);
                c.accept_connect(false, None).await;
                c.accept_subscribe(SubscribeReasonCode::Success(QoS::AtLeastOnce))
                    .await;
                c.send_request(1, "sensors//readings", b"not json", None)
                    .await;
                let Packet::PubAck(ack1) = c.read_packet().await.unwrap() else {
                    panic!("expected PUBACK(1) with no error publish");
                };
                assert_eq!(ack1.pkid, 1);

                c.send_request(2, "sensors/ok/readings", br#"{"id":2}"#, None)
                    .await;
                let Packet::Publish(resp) = c.read_packet().await.unwrap() else {
                    panic!("expected response PUBLISH");
                };
                assert_eq!(std::str::from_utf8(&resp.topic).unwrap(), "predictions/ok");
                c.send_puback(resp.pkid, PubAckReason::Success).await;
                let Packet::PubAck(ack2) = c.read_packet().await.unwrap() else {
                    panic!("expected PUBACK(2)");
                };
                assert_eq!(ack2.pkid, 2);
                c
            });
            let (stop, task, _) = start_server(srv, cfg, Some(metrics_listener)).await;
            let mut c = broker.await.unwrap();

            let (st, _, body) = call(metrics_addr, "GET", "/metrics", &[], "").await;
            assert_eq!(st, 200);
            assert!(
                body.contains("mallops_serve_requests_total{route=\"mqtt\",status=\"400\"} 1\n"),
                "{body}"
            );
            assert!(
                body.contains("mallops_serve_requests_total{route=\"mqtt\",status=\"200\"} 1\n"),
                "{body}"
            );

            stop.send(()).unwrap();
            let _ = c.read_packet().await;
            task.await.unwrap().unwrap();
            drop(_guard);

            let text = String::from_utf8(logs.lock().unwrap().clone()).unwrap();
            assert!(text.contains("WARN"), "expected WARN log, got:\n{text}");
            assert!(!text.contains("sensors//readings"), "topic leaked:\n{text}");
        }

        // 3. Default config + 65535-byte request topic + bad payload -> predictions/.../error > 65535
        //    -> warn without topic, ack, counted as error, server keeps going.
        {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            let metrics_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let metrics_addr = metrics_listener.local_addr().unwrap();
            let srv = Server::load(store.as_ref(), &pkg, &predictors(), ServeOptions::default())
                .await
                .unwrap();

            let logs: Arc<Mutex<Vec<u8>>> = Arc::new(Mutex::new(Vec::new()));
            let writer = Arc::clone(&logs);
            let sub = tracing_subscriber::fmt()
                .with_ansi(false)
                .with_max_level(tracing::Level::WARN)
                .with_writer(move || LogBuf(Arc::clone(&writer)))
                .finish();
            let _guard = tracing::subscriber::set_default(sub);

            let long_seg = "a".repeat(65535 - "sensors/".len() - "/readings".len());
            let long_topic = format!("sensors/{long_seg}/readings");
            assert_eq!(long_topic.len(), 65535);

            let broker = tokio::spawn(async move {
                let (s, _) = listener.accept().await.unwrap();
                let mut c = FakeBrokerConn::new(s);
                c.accept_connect(false, None).await;
                c.accept_subscribe(SubscribeReasonCode::Success(QoS::AtLeastOnce))
                    .await;
                c.send_request(1, &long_topic, b"not json", None).await;

                let Packet::PubAck(ack1) = c.read_packet().await.unwrap() else {
                    panic!("expected PUBACK(1) with no overlong error publish");
                };
                assert_eq!(ack1.pkid, 1);

                c.send_request(2, "sensors/a/readings", br#"{"id":2}"#, None)
                    .await;
                let Packet::Publish(resp) = c.read_packet().await.unwrap() else {
                    panic!("expected response PUBLISH");
                };
                assert_eq!(std::str::from_utf8(&resp.topic).unwrap(), "predictions/a");
                c.send_puback(resp.pkid, PubAckReason::Success).await;
                let Packet::PubAck(ack2) = c.read_packet().await.unwrap() else {
                    panic!("expected PUBACK(2)");
                };
                assert_eq!(ack2.pkid, 2);
                c
            });
            let (stop, task, _) =
                start_server(srv, base_cfg(port, "b2b-3"), Some(metrics_listener)).await;
            let mut c = broker.await.unwrap();

            let (st, _, body) = call(metrics_addr, "GET", "/metrics", &[], "").await;
            assert_eq!(st, 200);
            assert!(
                body.contains("mallops_serve_requests_total{route=\"mqtt\",status=\"400\"} 1\n"),
                "{body}"
            );

            stop.send(()).unwrap();
            let _ = c.read_packet().await;
            task.await.unwrap().unwrap();
            drop(_guard);

            let text = String::from_utf8(logs.lock().unwrap().clone()).unwrap();
            assert!(text.contains("WARN"), "expected WARN log, got:\n{text}");
            assert!(!text.contains("aaaaaaaa"), "topic leaked:\n{text}");
        }
    }

    /// B3: an error response that still exceeds broker `max_packet_size` even without properties
    /// warns without topic, acks, counts as error in metrics, and keeps the server alive.
    #[tokio::test]
    async fn mqtt_b3_oversized_error_response_warns_acks_and_continues() {
        struct LogBuf(Arc<Mutex<Vec<u8>>>);
        impl std::io::Write for LogBuf {
            fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(buf);
                Ok(buf.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let metrics_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let metrics_addr = metrics_listener.local_addr().unwrap();
        let store = new_store();
        let pkg = mock_package(&store, MOCK, "b3").await;
        let srv = Server::load(store.as_ref(), &pkg, &predictors(), ServeOptions::default())
            .await
            .unwrap();

        let logs: Arc<Mutex<Vec<u8>>> = Arc::new(Mutex::new(Vec::new()));
        let writer = Arc::clone(&logs);
        let sub = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_max_level(tracing::Level::WARN)
            .with_writer(move || LogBuf(Arc::clone(&writer)))
            .finish();
        let _guard = tracing::subscriber::set_default(sub);

        let broker = tokio::spawn(async move {
            let (s, _) = listener.accept().await.unwrap();
            let mut c = FakeBrokerConn::new(s);
            c.accept_connect(false, Some(160)).await;
            c.accept_subscribe(SubscribeReasonCode::Success(QoS::AtLeastOnce))
                .await;

            // 100-byte segment makes `predictions/<100 z>/error` + JSON error exceed 160 bytes.
            let big_topic = format!("sensors/{}/readings", "z".repeat(100));
            c.send_request(1, &big_topic, b"not json", None).await;

            let Packet::PubAck(ack1) = c.read_packet().await.unwrap() else {
                panic!("expected PUBACK(1) with no oversized error publish");
            };
            assert_eq!(ack1.pkid, 1);

            c.send_request(2, "sensors/a/readings", br#"{"id":2}"#, None)
                .await;
            let Packet::Publish(resp) = c.read_packet().await.unwrap() else {
                panic!("expected response PUBLISH");
            };
            assert_eq!(std::str::from_utf8(&resp.topic).unwrap(), "predictions/a");
            c.send_puback(resp.pkid, PubAckReason::Success).await;
            let Packet::PubAck(ack2) = c.read_packet().await.unwrap() else {
                panic!("expected PUBACK(2)");
            };
            assert_eq!(ack2.pkid, 2);
            c
        });

        let (stop, task, _) =
            start_server(srv, base_cfg(port, "b3-srv"), Some(metrics_listener)).await;
        let mut c = broker.await.unwrap();

        let (st, _, body) = call(metrics_addr, "GET", "/metrics", &[], "").await;
        assert_eq!(st, 200);
        assert!(
            body.contains("mallops_serve_requests_total{route=\"mqtt\",status=\"400\"} 1\n"),
            "{body}"
        );
        assert!(
            body.contains("mallops_serve_requests_total{route=\"mqtt\",status=\"200\"} 1\n"),
            "{body}"
        );

        stop.send(()).unwrap();
        let _ = c.read_packet().await;
        task.await.unwrap().unwrap();
        drop(_guard);

        let text = String::from_utf8(logs.lock().unwrap().clone()).unwrap();
        assert!(text.contains("WARN"), "expected WARN log, got:\n{text}");
        assert!(!text.contains("zzzzzzzz"), "topic leaked:\n{text}");
    }

    /// B4: with `qos: 0`, completing a request resets `consecutive_drops`, so 5 drops with a
    /// completed request in each connection do not kill the server.
    #[tokio::test]
    async fn mqtt_b4_qos0_five_drops_with_completed_request_each_survives() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let store = new_store();
        let pkg = mock_package(&store, MOCK, "b4").await;
        let (gated, started, release, _) = gated_predictors();

        let opts = ServeOptions {
            max_concurrency: 2,
            ..ServeOptions::default()
        };
        let srv = Server::load(store.as_ref(), &pkg, &gated, opts)
            .await
            .unwrap();
        let mut cfg = base_cfg(port, "b4-srv");
        cfg.qos = 0;

        let started_b = Arc::clone(&started);
        let release_b = Arc::clone(&release);
        let broker = tokio::spawn(async move {
            for round in 0..5u32 {
                let (s, _) = tokio::time::timeout(WAIT, listener.accept())
                    .await
                    .expect("expected reconnect from server")
                    .unwrap();
                if round > 0 {
                    // Release the previous round's gated task only after the server processed the
                    // drop and reconnected.
                    release_b.notify_waiters();
                }
                let mut c = FakeBrokerConn::new(s);
                c.accept_connect(round > 0, None).await;
                // Wait for SUBSCRIBE (skipping any retried QoS 0 publish from a prior round).
                loop {
                    match c.read_packet().await.unwrap() {
                        Packet::Subscribe(sub) => {
                            c.write_packet(Packet::SubAck(SubAck {
                                pkid: sub.pkid,
                                return_codes: vec![SubscribeReasonCode::Success(QoS::AtLeastOnce)],
                                properties: None,
                            }))
                            .await;
                            break;
                        }
                        Packet::Publish(_) => {}
                        other => panic!("round {round}: unexpected {other:?}"),
                    }
                }
                // 1. Completed request (must reset consecutive_drops).
                let ok_topic = format!("sensors/ok{round}/readings");
                let ok_resp = format!("predictions/ok{round}");
                c.send_request(1, &ok_topic, br#"{"gate":false}"#, None)
                    .await;
                let mut got_resp = false;
                let mut got_ack = false;
                while !(got_resp && got_ack) {
                    match c.read_packet().await.unwrap() {
                        Packet::Publish(p) if std::str::from_utf8(&p.topic).unwrap() == ok_resp => {
                            got_resp = true;
                        }
                        Packet::Publish(_) => {}
                        Packet::PubAck(ack) => {
                            assert_eq!(ack.pkid, 1);
                            got_ack = true;
                        }
                        other => panic!("round {round}: unexpected {other:?}"),
                    }
                }
                // 2. Start a gated request so work is in flight, then drop TCP.
                {
                    let mut n = pin!(started_b.notified());
                    n.as_mut().enable();
                    c.send_request(2, "sensors/drop/readings", br#"{"gate":true}"#, None)
                        .await;
                    tokio::time::timeout(WAIT, n).await.unwrap();
                }
                drop(c);
            }

            // 6th connection: server must still be alive and serve a new request.
            let (s, _) = tokio::time::timeout(WAIT, listener.accept())
                .await
                .expect("expected 6th connection after 5 drops")
                .unwrap();
            release_b.notify_waiters();
            let mut c = FakeBrokerConn::new(s);
            c.accept_connect(true, None).await;
            loop {
                match c.read_packet().await.unwrap() {
                    Packet::Subscribe(sub) => {
                        c.write_packet(Packet::SubAck(SubAck {
                            pkid: sub.pkid,
                            return_codes: vec![SubscribeReasonCode::Success(QoS::AtLeastOnce)],
                            properties: None,
                        }))
                        .await;
                        break;
                    }
                    Packet::Publish(_) => {}
                    other => panic!("final round: unexpected {other:?}"),
                }
            }
            c.send_request(
                9,
                "sensors/final/readings",
                br#"{"gate":false,"id":9}"#,
                None,
            )
            .await;
            let mut got_resp = false;
            let mut got_ack = false;
            while !(got_resp && got_ack) {
                match c.read_packet().await.unwrap() {
                    Packet::Publish(p)
                        if std::str::from_utf8(&p.topic).unwrap() == "predictions/final" =>
                    {
                        got_resp = true;
                    }
                    Packet::Publish(_) => {}
                    Packet::PubAck(ack) => {
                        assert_eq!(ack.pkid, 9);
                        got_ack = true;
                    }
                    other => panic!("final round: unexpected {other:?}"),
                }
            }
            c
        });

        let (stop, task, _) = start_server(srv, cfg, None).await;
        let mut c = broker.await.unwrap();
        stop.send(()).unwrap();
        let _ = c.read_packet().await;
        task.await.unwrap().unwrap();
    }

    /// M2 (D2): with `max_concurrency: 1`, two concurrent requests both wait for a permit and
    /// both receive 200 OK (never 503).
    #[tokio::test]
    async fn mqtt_m2_permit_wait_never_503() {
        let port = test_broker::start();
        let store = new_store();
        let pkg = mock_package(&store, MOCK, "m2p").await;
        let (gated, started, release, _) = gated_predictors();
        let opts = ServeOptions {
            max_concurrency: 1,
            ..ServeOptions::default()
        };
        let srv = Server::load(store.as_ref(), &pkg, &gated, opts)
            .await
            .unwrap();

        let mut client = TestClient::connect(port, "m2p-cli", &["predictions/#"]).await;
        let (stop, task, mut hook_rx) = start_server(srv, base_cfg(port, "m2p-srv"), None).await;
        wait_hook(&mut hook_rx, TestHookEvent::SubAck).await;

        client
            .publish("sensors/one/readings", br#"{"gate":true,"id":1}"#, None)
            .await;
        tokio::time::timeout(WAIT, started.notified())
            .await
            .unwrap();
        // Second request arrives while the sole concurrency permit is held.
        client
            .publish("sensors/two/readings", br#"{"gate":false,"id":2}"#, None)
            .await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(
            client.rx.try_recv().is_err(),
            "second request must wait for permit rather than fail fast"
        );

        release.notify_waiters();
        let mut got = Vec::new();
        for _ in 0..2 {
            let r = client.recv().await;
            let topic = std::str::from_utf8(&r.topic).unwrap().to_owned();
            let v: Value = serde_json::from_slice(&r.payload).unwrap();
            got.push((topic, v["id"].as_i64().unwrap()));
        }
        got.sort_by_key(|(_, id)| *id);
        assert_eq!(
            got,
            vec![("predictions/one".into(), 1), ("predictions/two".into(), 2),]
        );

        stop.send(()).unwrap();
        task.await.unwrap().unwrap();
    }

    /// M2 (D3): CONNECT advertises `receive_maximum = min(max_concurrency, 65535)` and
    /// `max_packet_size = max_body_bytes + 64 KiB`.
    #[tokio::test]
    async fn mqtt_m2_connect_advertises_receive_maximum_and_max_packet_size() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let store = new_store();
        let pkg = mock_package(&store, MOCK, "m2c").await;
        let opts = ServeOptions {
            max_concurrency: 7,
            max_body_bytes: 1234,
            ..ServeOptions::default()
        };
        let srv = Server::load(store.as_ref(), &pkg, &predictors(), opts)
            .await
            .unwrap();

        let broker = tokio::spawn(async move {
            let (s, _) = listener.accept().await.unwrap();
            let mut c = FakeBrokerConn::new(s);
            let connect = c.accept_connect(false, None).await;
            let props = connect.properties.expect("expected CONNECT properties");
            assert_eq!(props.receive_maximum, Some(7));
            assert_eq!(
                props.max_packet_size,
                Some(1234 + PACKET_HEADER_HEADROOM as u32)
            );
            c.accept_subscribe(SubscribeReasonCode::Success(QoS::AtLeastOnce))
                .await;
            c
        });

        let (stop, task, _) = start_server(srv, base_cfg(port, "m2c-srv"), None).await;
        let mut c = broker.await.unwrap();
        stop.send(()).unwrap();
        let _ = c.read_packet().await;
        task.await.unwrap().unwrap();
    }

    /// M2 (D3) + M5: QoS 0 messages beyond `max(max_concurrency, 128)` are dropped, and the
    /// warning log is rate-limited with `is_power_of_two()`.
    #[tokio::test]
    async fn mqtt_m2_qos0_in_flight_limit_drops_excess_and_rate_limits_warn() {
        struct LogBuf(Arc<Mutex<Vec<u8>>>);
        impl std::io::Write for LogBuf {
            fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(buf);
                Ok(buf.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let store = new_store();
        let pkg = mock_package(&store, MOCK, "m2lim").await;
        let (gated, started, release, _) = gated_predictors();
        let opts = ServeOptions {
            max_concurrency: 1,
            ..ServeOptions::default()
        };
        let srv = Server::load(store.as_ref(), &pkg, &gated, opts)
            .await
            .unwrap();

        let logs: Arc<Mutex<Vec<u8>>> = Arc::new(Mutex::new(Vec::new()));
        let writer = Arc::clone(&logs);
        let sub = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_max_level(tracing::Level::WARN)
            .with_writer(move || LogBuf(Arc::clone(&writer)))
            .finish();
        let _guard = tracing::subscriber::set_default(sub);

        let started_b = Arc::clone(&started);
        let release_b = Arc::clone(&release);
        let broker = tokio::spawn(async move {
            let (s, _) = listener.accept().await.unwrap();
            let mut c = FakeBrokerConn::new(s);
            c.accept_connect(false, None).await;
            c.accept_subscribe(SubscribeReasonCode::Success(QoS::AtLeastOnce))
                .await;

            c.send_qos0_request("sensors/a/readings", br#"{"gate":true,"id":0}"#, None)
                .await;
            tokio::time::timeout(WAIT, started_b.notified())
                .await
                .unwrap();
            for i in 1..128u32 {
                let body = format!(r#"{{"gate":false,"id":{i}}}"#);
                c.send_qos0_request("sensors/a/readings", body.as_bytes(), None)
                    .await;
            }
            // 3 excess QoS 0 messages beyond the 128 cap must all be dropped.
            for i in 0..3u32 {
                let body = format!(r#"{{"gate":false,"id":{i}}}"#);
                c.send_qos0_request("sensors/extra/readings", body.as_bytes(), None)
                    .await;
            }
            tokio::time::sleep(Duration::from_millis(80)).await;
            release_b.notify_waiters();

            let mut got_a = 0usize;
            while got_a < 128 {
                match c.read_packet().await.unwrap() {
                    Packet::Publish(p) => {
                        c.send_puback(p.pkid, PubAckReason::Success).await;
                        let topic = std::str::from_utf8(&p.topic).unwrap();
                        assert_ne!(
                            topic, "predictions/extra",
                            "excess QoS 0 request should have been dropped at limit"
                        );
                        if topic == "predictions/a" {
                            got_a += 1;
                        }
                    }
                    Packet::PingReq => c.write_packet(Packet::PingResp).await,
                    _ => {}
                }
            }
            c.send_request(1, "sensors/done/readings", br#"{"gate":false}"#, None)
                .await;
            let mut got_done = false;
            let mut got_ack = false;
            while !(got_done && got_ack) {
                match c.read_packet().await.unwrap() {
                    Packet::Publish(p) => {
                        c.send_puback(p.pkid, PubAckReason::Success).await;
                        let topic = std::str::from_utf8(&p.topic).unwrap();
                        assert_ne!(topic, "predictions/extra");
                        if topic == "predictions/done" {
                            got_done = true;
                        }
                    }
                    Packet::PubAck(ack) => {
                        assert_eq!(ack.pkid, 1);
                        got_ack = true;
                    }
                    Packet::PingReq => c.write_packet(Packet::PingResp).await,
                    _ => {}
                }
            }
            c
        });

        let (stop, task, _) = start_server(srv, base_cfg(port, "m2lim-srv"), None).await;
        let mut c = broker.await.unwrap();
        stop.send(()).unwrap();
        let _ = c.read_packet().await;
        task.await.unwrap().unwrap();
        drop(_guard);

        let text = String::from_utf8(logs.lock().unwrap().clone()).unwrap();
        assert!(text.contains("dropped=1"), "expected dropped=1:\n{text}");
        assert!(text.contains("dropped=2"), "expected dropped=2:\n{text}");
        assert!(
            !text.contains("dropped=3"),
            "dropped=3 should be suppressed by power-of-two rate limit:\n{text}"
        );
    }

    /// M2 (D7): incoming `PUBACK` on a response resets `consecutive_drops` even when no request
    /// `PUBACK` has been flushed yet (blocked behind a gated earlier request).
    #[tokio::test]
    async fn mqtt_m2_incoming_puback_resets_drop_counter() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let store = new_store();
        let pkg = mock_package(&store, MOCK, "m2rst").await;
        let (gated, started, release, _) = gated_predictors();
        let opts = ServeOptions {
            max_concurrency: 2,
            ..ServeOptions::default()
        };
        let srv = Server::load(store.as_ref(), &pkg, &gated, opts)
            .await
            .unwrap();

        let started_b = Arc::clone(&started);
        let release_b = Arc::clone(&release);
        let broker = tokio::spawn(async move {
            for round in 0..5u32 {
                let (s, _) = tokio::time::timeout(WAIT, listener.accept())
                    .await
                    .expect("expected reconnect")
                    .unwrap();
                if round > 0 {
                    release_b.notify_waiters();
                }
                let mut c = FakeBrokerConn::new(s);
                c.accept_connect(round > 0, None).await;
                loop {
                    match c.read_packet().await.unwrap() {
                        Packet::Subscribe(sub) => {
                            c.write_packet(Packet::SubAck(SubAck {
                                pkid: sub.pkid,
                                return_codes: vec![SubscribeReasonCode::Success(QoS::AtLeastOnce)],
                                properties: None,
                            }))
                            .await;
                            break;
                        }
                        Packet::Publish(p) => {
                            c.send_puback(p.pkid, PubAckReason::Success).await;
                        }
                        _ => {}
                    }
                }
                // Req 1 holds the head of the FIFO ack queue so no Outgoing::PubAck can fire.
                c.send_request(1, "sensors/slow/readings", br#"{"gate":true}"#, None)
                    .await;
                tokio::time::timeout(WAIT, started_b.notified())
                    .await
                    .unwrap();
                // Req 2 finishes and receives Incoming(Packet::PubAck), resetting consecutive_drops.
                let fast_topic = format!("sensors/fast{round}/readings");
                let fast_resp = format!("predictions/fast{round}");
                c.send_request(2, &fast_topic, br#"{"gate":false}"#, None)
                    .await;
                loop {
                    match c.read_packet().await.unwrap() {
                        Packet::Publish(p) => {
                            c.send_puback(p.pkid, PubAckReason::Success).await;
                            if std::str::from_utf8(&p.topic).unwrap() == fast_resp {
                                break;
                            }
                        }
                        Packet::PubAck(ack) => {
                            panic!("unexpected Outgoing::PubAck({:?}) behind gated req 1", ack);
                        }
                        _ => {}
                    }
                }
                // Let the server process Incoming(Packet::PubAck) before dropping TCP.
                tokio::time::sleep(Duration::from_millis(25)).await;
                drop(c);
            }

            // 6th connection must succeed because each round's Incoming(PubAck) reset the counter.
            let (s, _) = tokio::time::timeout(WAIT, listener.accept())
                .await
                .expect("expected 6th connection after 5 drops")
                .unwrap();
            release_b.notify_waiters();
            let mut c = FakeBrokerConn::new(s);
            c.accept_connect(true, None).await;
            loop {
                match c.read_packet().await.unwrap() {
                    Packet::Subscribe(sub) => {
                        c.write_packet(Packet::SubAck(SubAck {
                            pkid: sub.pkid,
                            return_codes: vec![SubscribeReasonCode::Success(QoS::AtLeastOnce)],
                            properties: None,
                        }))
                        .await;
                        break;
                    }
                    Packet::Publish(p) => {
                        c.send_puback(p.pkid, PubAckReason::Success).await;
                    }
                    _ => {}
                }
            }
            c.send_request(9, "sensors/final/readings", br#"{"gate":false}"#, None)
                .await;
            let mut got_resp = false;
            let mut got_ack = false;
            while !(got_resp && got_ack) {
                match c.read_packet().await.unwrap() {
                    Packet::Publish(p) => {
                        c.send_puback(p.pkid, PubAckReason::Success).await;
                        if std::str::from_utf8(&p.topic).unwrap() == "predictions/final" {
                            got_resp = true;
                        }
                    }
                    Packet::PubAck(ack) => {
                        assert_eq!(ack.pkid, 9);
                        got_ack = true;
                    }
                    _ => {}
                }
            }
            c
        });

        let (stop, task, _) = start_server(srv, base_cfg(port, "m2rst-srv"), None).await;
        let mut c = broker.await.unwrap();
        stop.send(()).unwrap();
        let _ = c.read_packet().await;
        task.await.unwrap().unwrap();
    }

    /// M2 (D7): shutdown gives up after `drain_limit`, sends DISCONNECT, and returns `Ok(())`.
    #[tokio::test]
    async fn mqtt_m2_shutdown_gives_up_after_drain_limit() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let store = new_store();
        let pkg = mock_package(&store, MOCK, "m2drain").await;
        let (gated, started, _release, _) = gated_predictors();
        let mut srv = Server::load(store.as_ref(), &pkg, &gated, ServeOptions::default())
            .await
            .unwrap();
        srv.drain_limit = Duration::from_millis(80);

        let started_b = Arc::clone(&started);
        let broker = tokio::spawn(async move {
            let (s, _) = listener.accept().await.unwrap();
            let mut c = FakeBrokerConn::new(s);
            c.accept_connect(false, None).await;
            c.accept_subscribe(SubscribeReasonCode::Success(QoS::AtLeastOnce))
                .await;
            c.send_request(1, "sensors/stuck/readings", br#"{"gate":true}"#, None)
                .await;
            tokio::time::timeout(WAIT, started_b.notified())
                .await
                .unwrap();
            c
        });

        let (stop, task, _) = start_server(srv, base_cfg(port, "m2drain-srv"), None).await;
        let mut c = broker.await.unwrap();
        stop.send(()).unwrap();

        let disc = c.read_packet().await;
        assert!(matches!(disc, Some(Packet::Disconnect(_))), "{disc:?}");
        tokio::time::timeout(Duration::from_secs(1), task)
            .await
            .expect("run_mqtt did not stop after drain_limit")
            .unwrap()
            .unwrap();
    }

    /// M2 (D5): when correlation properties push an error over broker `max_packet_size`,
    /// `publish_error` retries without properties and succeeds.
    #[tokio::test]
    async fn mqtt_m2_error_retried_without_properties_when_too_large() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let store = new_store();
        let pkg = mock_package(&store, MOCK, "m2ep").await;
        let srv = Server::load(store.as_ref(), &pkg, &predictors(), ServeOptions::default())
            .await
            .unwrap();

        let broker = tokio::spawn(async move {
            let (s, _) = listener.accept().await.unwrap();
            let mut c = FakeBrokerConn::new(s);
            c.accept_connect(false, Some(150)).await;
            c.accept_subscribe(SubscribeReasonCode::Success(QoS::AtLeastOnce))
                .await;

            // 180-byte correlation_data pushes the error packet over 150 bytes; without properties
            // it fits well under 150 bytes.
            c.send_request(
                1,
                "sensors/a/readings",
                b"not json",
                Some(PublishProperties {
                    correlation_data: Some(axum::body::Bytes::from(vec![b'c'; 180])),
                    ..Default::default()
                }),
            )
            .await;

            let Packet::Publish(err_pub) = c.read_packet().await.unwrap() else {
                panic!("expected error PUBLISH retried without properties");
            };
            assert_eq!(
                std::str::from_utf8(&err_pub.topic).unwrap(),
                "predictions/a/error"
            );
            assert!(err_pub.size() <= 150);
            assert!(
                err_pub
                    .properties
                    .as_ref()
                    .and_then(|p| p.correlation_data.as_ref())
                    .is_none(),
                "retried error should have no correlation_data"
            );
            assert_eq!(
                serde_json::from_slice::<Value>(&err_pub.payload).unwrap()["status"],
                400
            );
            c.send_puback(err_pub.pkid, PubAckReason::Success).await;

            let Packet::PubAck(ack) = c.read_packet().await.unwrap() else {
                panic!("expected PUBACK(1)");
            };
            assert_eq!(ack.pkid, 1);
            c
        });

        let (stop, task, _) = start_server(srv, base_cfg(port, "m2ep-srv"), None).await;
        let mut c = broker.await.unwrap();
        stop.send(()).unwrap();
        let _ = c.read_packet().await;
        task.await.unwrap().unwrap();
    }

    /// M2 (D4): `eventloop.clean()` after `resume` discards any `ManualAck` enqueued before the
    /// dispatcher processed `LoopEvent::Error`, so it never leaks as a stale `PUBACK` on reconnect.
    #[tokio::test]
    async fn mqtt_m2_poll_loop_clean_discards_late_manual_ack() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let mut opts = MqttOptions::new("m2clean-srv", ("127.0.0.1", port));
        opts.set_clean_start(false);
        opts.set_ack_mode(AckMode::Manual);
        opts.set_session_store(SubscriberSessionStore(Some(3600)));

        let (client, eventloop) = AsyncClient::builder(opts).capacity(32).build();
        let (ev_tx, mut ev_rx) = mpsc::unbounded_channel();
        let max_pkt = Arc::new(AtomicU32::new(0));
        let (timing, _) = fast_timing();
        let _poller = AbortOnDrop(tokio::spawn(poll_loop(eventloop, ev_tx, max_pkt, timing)));

        // Connection 1: deliver QoS 1 publish pkid 7, then drop TCP.
        let (s1, _) = listener.accept().await.unwrap();
        let mut c1 = FakeBrokerConn::new(s1);
        c1.accept_connect(false, None).await;
        c1.send_request(7, "sensors/a/readings", br#"{"x":1}"#, None)
            .await;

        let ack = loop {
            match tokio::time::timeout(WAIT, ev_rx.recv())
                .await
                .unwrap()
                .unwrap()
            {
                LoopEvent::Event(ev) => {
                    if let Event::Incoming(Packet::Publish(p)) = *ev {
                        break client.prepare_ack(&p).expect("expected ManualAck");
                    }
                }
                LoopEvent::Error { message, .. } => panic!("unexpected error: {message}"),
            }
        };
        drop(c1);

        // Wait until poll_loop hits the error and pauses on `resume`.
        let resume = loop {
            match tokio::time::timeout(WAIT, ev_rx.recv())
                .await
                .unwrap()
                .unwrap()
            {
                LoopEvent::Error { resume, .. } => break resume,
                LoopEvent::Event(_) => {}
            }
        };
        // Enqueue the ManualAck right before resuming (simulating an ack raced with the drop).
        client.try_manual_ack(ack).unwrap();
        resume.send(()).unwrap();

        // Connection 2: accept reconnect, then publish a sentinel; no stale PUBACK(7) and no
        // Unsolicited(7) eventloop error may occur.
        let (s2, _) = tokio::time::timeout(WAIT, listener.accept())
            .await
            .unwrap()
            .unwrap();
        let mut c2 = FakeBrokerConn::new(s2);
        c2.accept_connect(true, None).await;
        client
            .try_publish(
                "sentinel/done",
                b"ok".as_slice(),
                PublishOptions::new(QoS::AtLeastOnce),
            )
            .unwrap();

        let broker = tokio::spawn(async move {
            loop {
                match c2.read_packet().await.expect("connection 2 closed") {
                    Packet::PubAck(ack) => {
                        panic!("stale PUBACK({}) leaked across reconnect", ack.pkid);
                    }
                    Packet::Publish(p)
                        if std::str::from_utf8(&p.topic).unwrap() == "sentinel/done" =>
                    {
                        c2.send_puback(p.pkid, PubAckReason::Success).await;
                        break;
                    }
                    _ => {}
                }
            }
            c2
        });

        loop {
            match tokio::time::timeout(WAIT, ev_rx.recv())
                .await
                .unwrap()
                .unwrap()
            {
                LoopEvent::Error { message, .. } => {
                    panic!(
                        "eventloop errored after reconnect (stale ManualAck not cleaned): {message}"
                    );
                }
                LoopEvent::Event(ev) => {
                    if matches!(*ev, Event::Incoming(Packet::PubAck(_))) {
                        break;
                    }
                }
            }
        }
        let _c2 = broker.await.unwrap();
    }
}
