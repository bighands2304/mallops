//! The scheduler of `mallops api --triggers` (ADR-0015 D2–D4): one task that waits for the next
//! fire of `triggers.schedule`, for an alert signal (`POST /v1/triggers/alert`) or for a change of
//! the data of a source (`triggers.new_data`), waits for the active run, starts one run and starts
//! over. Fires and signals during a run are therefore
//! coalesced into one run after it.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::fs::File;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use super::runs::{ApiRun, Runs, StartBody, start_run};
use super::{Api, ApiError, blocking, env_lookup, load_config, read_pipeline};
use crate::cron::Cron;
use crate::inspect::checked;
use crate::load_str;
use crate::probe::{Reading, Source};
use crate::run::{
    StoreKind, base_dir, check_backends, lock_file_name, open_store, parse_store_kind,
    try_lock_file,
};
use anyhow::Context as _;
use axum::Json;
use axum::extract::State;
use mallops_core::lineage::Timestamp;
use tokio::sync::watch;

/// Longest sleep before the file and the wall clock are read again.
const TICK: u64 = 60;

/// The scheduler's lock on a `local` store, held as long as the returned file. It is not the lock
/// of the runs, which the scheduled ones take themselves.
pub(super) fn lock(file: &Path) -> anyhow::Result<Option<File>> {
    let cfg = load_config(file, true).map_err(|e| anyhow::anyhow!("--triggers: {}", e.message))?;
    check_backends(&cfg).context("--triggers")?;
    if !matches!(parse_store_kind(&cfg.store.kind)?, StoreKind::Local) {
        return Ok(None);
    }
    anyhow::ensure!(
        !cfg.store.path.contains("${env:"),
        "--triggers: `store.path` uses an environment variable that is not set: `{}`",
        cfg.store.path
    );
    let base = base_dir(file);
    // Creates the store directory, which a pipeline that never ran does not have.
    open_store(base, &cfg)?;
    let path = base
        .join(&cfg.store.path)
        .join(lock_file_name("triggers", &cfg.name));
    try_lock_file(&path)?.with_context(|| {
        format!(
            "another `mallops api --triggers` is scheduling pipeline `{}` (lock {})",
            cfg.name,
            path.display()
        )
    })
}

/// Without `--triggers`: says that `triggers:` in the file is not used.
pub(super) fn warn_unused(file: &Path) {
    let scheduled = load_config(file, true)
        .ok()
        .and_then(|c| c.triggers)
        .is_some_and(|t| !t.schedule.is_empty() || t.alerts || t.new_data);
    if scheduled {
        eprintln!("warning: `triggers:` is ignored without `--triggers`: nothing starts by itself");
    }
}

/// Answer of `GET /v1/triggers`.
#[derive(serde::Serialize, schemars::JsonSchema)]
pub(super) struct TriggersReport {
    /// The API runs with `--triggers`: without it nothing starts by itself.
    scheduler: bool,
    /// `triggers.schedule` of the file: cron expressions, UTC.
    schedule: Vec<String>,
    /// `triggers.alerts` of the file.
    alerts: bool,
    /// `triggers.new_data` of the file.
    new_data: bool,
    /// The next fire of the schedule (RFC 3339, UTC); `null` when the scheduler is off or nothing
    /// is scheduled. If a run is active at that moment, the scheduled one starts after it.
    #[schemars(with = "Option<String>")]
    next_fire: Option<Timestamp>,
}

/// `GET /v1/triggers`: the triggers of the file as it is now and whether they are on.
pub(super) async fn status(State(api): State<Arc<Api>>) -> Result<Json<TriggersReport>, ApiError> {
    let file = api.file.clone();
    let scheduler = api.signals.is_some();
    blocking(move || report(&file, scheduler, now()))
        .await?
        .map(Json)
}

/// The report on `file` at `now`, validated like the scheduler does.
fn report(file: &Path, scheduler: bool, now: u64) -> Result<TriggersReport, ApiError> {
    let bytes = read_pipeline(file)?;
    let src = String::from_utf8_lossy(&bytes);
    let pipeline = checked(load_str(&src, file, &env_lookup(None))).map_err(ApiError::invalid)?;
    let crons = check_backends(pipeline.config()).map_err(ApiError::internal)?;
    let triggers = pipeline.config().triggers.as_ref();
    let next = scheduler
        .then(|| crons.iter().filter_map(|c| c.next_after(now)).min())
        .flatten();
    Ok(TriggersReport {
        scheduler,
        schedule: triggers.map(|t| t.schedule.clone()).unwrap_or_default(),
        alerts: triggers.is_some_and(|t| t.alerts),
        new_data: triggers.is_some_and(|t| t.new_data),
        next_fire: next.map(|n| Timestamp::new(UNIX_EPOCH + Duration::from_secs(n))),
    })
}

/// Runs the scheduler until the API shuts down.
pub(super) async fn run(api: &Api, signals: &mut watch::Receiver<()>) {
    let mut clock = Clock::default();
    let watch = RefCell::new(Watch::default());
    let enabled = async || new_data_on(&api.file).await;
    let probe = async || probe_sources(&api.file).await;
    schedule(
        &api.runs,
        signals,
        async || next_fire(&api.file, &mut clock).await,
        async || new_data(&watch, &enabled, &probe, Duration::from_secs(TICK)).await,
        async || rebase(&watch, &enabled, &probe).await,
        async || start_run(api, StartBody::default(), true).await,
    )
    .await;
}

/// ADR-0015 D3: `fire` returns at the next fire counted from its call, `signals` changes at each
/// alert, `new_data` returns at a change of the data, `rebase` takes the data as seen by the run
/// that is about to start, `start` starts a run. Signals and changes during a run are one run
/// after it.
async fn schedule(
    runs: &Runs,
    signals: &mut watch::Receiver<()>,
    mut fire: impl AsyncFnMut(),
    mut new_data: impl AsyncFnMut(),
    mut rebase: impl AsyncFnMut(),
    mut start: impl AsyncFnMut() -> Result<Arc<ApiRun>, ApiError>,
) {
    loop {
        tokio::select! {
            () = fire() => {}
            Ok(()) = signals.changed() => {}
            () = new_data() => {}
        }
        loop {
            runs.idle().await;
            // What arrived up to here is what this run answers.
            signals.mark_unchanged();
            rebase().await;
            match start().await {
                Ok(run) => {
                    eprintln!("trigger: run {} started", run.id);
                    // Apart, so that the fires during the run are seen.
                    tokio::spawn(async move {
                        let status = run.ended().await;
                        eprintln!("trigger: run {} {status}", run.id);
                    });
                    break;
                }
                // A manual run got in first.
                Err(e) if e.code == "run_active" => {}
                Err(e) if e.code == "shutting_down" => return,
                Err(e) => {
                    eprintln!("trigger: {}", e.message);
                    break;
                }
            }
        }
    }
}

/// A reading of all the sources, or why there is none.
type Probe = Result<BTreeMap<String, Source>, String>;

/// What the scheduler knows of a source.
#[derive(Default)]
struct Node {
    key: String,
    /// The last fingerprint taken as seen by a run (or by the first reading).
    good: Option<String>,
    /// A new fingerprint seen once: it counts after a second equal reading.
    pending: Option<String>,
    /// The error of the source was already reported.
    warned: bool,
}

/// The sources as last seen, shared by the wait for a change and the re-reading before a run.
#[derive(Default)]
struct Watch {
    nodes: BTreeMap<String, Node>,
    /// The failure of the whole probe was already reported.
    warned: bool,
}

impl Watch {
    /// One reading; returns whether a source has a new fingerprint that two readings in a row
    /// agree on (which then becomes the one seen) and any warnings to log.
    fn observe(&mut self, probe: Probe) -> (bool, Vec<String>) {
        self.apply(probe, false)
    }

    /// A reading taken before a run: its fingerprints are the ones seen, whatever changed.
    fn rebase(&mut self, probe: Probe) -> Vec<String> {
        self.apply(probe, true).1
    }

    fn apply(&mut self, probe: Probe, rebase: bool) -> (bool, Vec<String>) {
        let mut warnings = Vec::new();
        let sources = match probe {
            Ok(s) => {
                self.warned = false;
                s
            }
            Err(e) => {
                if !std::mem::replace(&mut self.warned, true) {
                    warnings.push(format!("the probe failed: {e}"));
                }
                return (false, warnings);
            }
        };
        // A source that is gone is forgotten.
        self.nodes.retain(|name, _| sources.contains_key(name));
        let mut changed = false;
        for (name, s) in sources {
            let fresh = self.nodes.get(&name).is_none_or(|n| n.key != s.key);
            let node = self.nodes.entry(name.clone()).or_default();
            if fresh {
                *node = Node {
                    key: s.key,
                    ..Node::default()
                };
            }
            let Some(fp) = s.fingerprint else {
                if let Some(e) = s.error
                    && !std::mem::replace(&mut node.warned, true)
                {
                    warnings.push(format!("source `{name}`: {e}"));
                }
                node.pending = None;
                continue;
            };
            node.warned = false;
            if fresh || rebase || node.good.as_ref() == Some(&fp) {
                node.good = Some(fp);
                node.pending = None;
            } else if node.pending.as_ref() == Some(&fp) {
                node.good = Some(fp);
                node.pending = None;
                changed = true;
            } else {
                node.pending = Some(fp);
            }
        }
        (changed, warnings)
    }
}

/// Logs the warnings produced by one reading of the sources.
fn warn_data(warnings: Vec<String>) {
    for w in warnings {
        eprintln!("warning: trigger: new data: {w}");
    }
}

/// Returns at a change of the data of a source, reading every `tick`; never if `triggers.new_data`
/// is off. Turning it off forgets the baseline; an unreadable or invalid file keeps it.
async fn new_data(
    watch: &RefCell<Watch>,
    enabled: &impl AsyncFn() -> Option<bool>,
    probe: &impl AsyncFn() -> Probe,
    tick: Duration,
) {
    loop {
        match enabled().await {
            Some(true) => {
                let reading = probe().await;
                let (changed, warnings) = watch.borrow_mut().observe(reading);
                warn_data(warnings);
                if changed {
                    return;
                }
            }
            Some(false) => {
                watch.take();
            }
            None => {}
        }
        tokio::time::sleep(tick).await;
    }
}

/// Before a triggered run: its data is what the next change is compared to.
/// Manual runs (`POST /v1/runs`, `mallops run`) do not pass through here and do not update the
/// baseline.
async fn rebase(
    watch: &RefCell<Watch>,
    enabled: &impl AsyncFn() -> Option<bool>,
    probe: &impl AsyncFn() -> Probe,
) {
    if enabled().await == Some(true) {
        let reading = probe().await;
        let warnings = watch.borrow_mut().rebase(reading);
        warn_data(warnings);
    }
}

/// `triggers.new_data` of the file as it is now: `None` if the file cannot be read or parsed.
async fn new_data_on(file: &Path) -> Option<bool> {
    let path = file.to_owned();
    blocking(move || load_config(&path, true).ok())
        .await
        .ok()
        .flatten()
        .map(|c| c.triggers.is_some_and(|t| t.new_data))
}

/// Runs `mallops -f FILE __probe-sources` in a child process.
// ponytail: the child hashes every file of a source at each TICK; a very large CSV costs that
// each minute. Way out: compare mtime and size first and hash only if they changed.
async fn probe_sources(file: &Path) -> Probe {
    let exe = std::env::current_exe().map_err(|e| e.to_string())?;
    let out = tokio::process::Command::new(exe)
        .arg("-f")
        .arg(file)
        .arg("__probe-sources")
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true)
        .output()
        .await
        .map_err(|e| e.to_string())?;
    if !out.status.success() {
        let err = String::from_utf8_lossy(&out.stderr);
        return Err(format!("{}: {}", out.status, err.trim()));
    }
    serde_json::from_slice::<Reading>(&out.stdout)
        .map(|r| r.sources)
        .map_err(|e| format!("unreadable output: {e}"))
}

/// Returns at the first fire after this call.
async fn next_fire(file: &Path, clock: &mut Clock) {
    clock.restart(now());
    loop {
        let path = file.to_owned();
        let read = blocking(move || crons(&path))
            .await
            .unwrap_or_else(|e| Err(anyhow::anyhow!(e.message)));
        let (wait, warning) = clock.tick(read, now());
        if let Some(w) = warning {
            eprintln!("warning: trigger: nothing fires: {w}");
        }
        let Some(wait) = wait else {
            return;
        };
        tokio::time::sleep(Duration::from_secs(wait)).await;
    }
}

/// What the scheduler remembers between two readings of the file.
#[derive(Default)]
struct Clock {
    /// Fires after this instant are still due.
    from: u64,
    /// The schedule last read, empty if the file was invalid.
    last: Option<Vec<Cron>>,
    /// The invalid file was already reported.
    warned: bool,
}

impl Clock {
    fn restart(&mut self, now: u64) {
        self.from = now;
        self.last = None;
    }

    /// One reading of the file at `now`: the seconds to sleep (`None`: fire) and the warning of an
    /// invalid file, given only once.
    fn tick(&mut self, read: anyhow::Result<Vec<Cron>>, now: u64) -> (Option<u64>, Option<String>) {
        let (crons, warning) = match read {
            Ok(c) => {
                self.warned = false;
                (c, None)
            }
            Err(e) => {
                let first = !std::mem::replace(&mut self.warned, true);
                (Vec::new(), first.then(|| format!("{e:#}")))
            }
        };
        // What was due while the file was invalid or had another schedule is not recovered.
        if self.last.as_ref().is_some_and(|l| *l != crons) {
            self.from = now;
        }
        let wait = wait(&crons, self.from, now);
        self.from = now;
        self.last = Some(crons);
        (wait, warning)
    }
}

/// The schedule of `file`, validated like `mallops validate` does.
fn crons(file: &Path) -> anyhow::Result<Vec<Cron>> {
    let bytes = read_pipeline(file).map_err(|e| anyhow::anyhow!(e.message))?;
    let src = String::from_utf8_lossy(&bytes);
    let pipeline = load_str(&src, file, &env_lookup(None))?;
    check_backends(pipeline.config())
}

/// `None` if a fire fell after `from` and not after `now`; otherwise the seconds to sleep.
fn wait(crons: &[Cron], from: u64, now: u64) -> Option<u64> {
    if crons
        .iter()
        .any(|c| c.next_after(from).is_some_and(|n| n <= now))
    {
        return None;
    }
    let next = crons.iter().filter_map(|c| c.next_after(now)).min();
    Some(next.map_or(TICK, |n| (n - now).min(TICK)))
}

fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

#[cfg(test)]
mod tests {
    use std::cell::{Cell, RefCell};
    use std::process::Stdio;

    use tokio::process::Command;
    use tokio::sync::watch;
    use tokio::time::{sleep, timeout};

    use super::*;

    /// A run process that only ends when cancelled (and then killed): `child_ignores_stdin` of
    /// the tests of `runs`.
    fn child() -> std::io::Result<tokio::process::Child> {
        Command::new(std::env::current_exe()?)
            .args(["child_ignores_stdin", "--ignored"])
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .kill_on_drop(true)
            .spawn()
    }

    /// Long enough for the scheduler to do all it can.
    async fn settle() {
        sleep(Duration::from_millis(100)).await;
    }

    /// A reading of the sources: `(node, key, fingerprint)`.
    fn reading(nodes: &[(&str, &str, Option<&str>)]) -> Probe {
        Ok(nodes
            .iter()
            .map(|&(n, key, fp)| {
                let s = Source {
                    key: key.to_owned(),
                    fingerprint: fp.map(str::to_owned),
                    error: None,
                };
                (n.to_owned(), s)
            })
            .collect())
    }

    /// The only source `a`, of key `k`, with a fingerprint.
    fn data(fp: &str) -> Probe {
        reading(&[("a", "k", Some(fp))])
    }

    /// Runs `body` next to a scheduler whose fires are sent on the channel, and counts its runs.
    /// Like the clock, a fire is only seen if the scheduler is waiting for it.
    fn with_scheduler(
        body: impl AsyncFnOnce(&Runs, &watch::Sender<()>, &watch::Sender<()>, &Cell<usize>),
    ) {
        let idle = RefCell::new(reading(&[]));
        with_data(false, &idle, Duration::from_secs(10), async |r, f, a, s| {
            body(r, f, a, s).await;
        });
    }

    /// As `with_scheduler`, with `triggers.new_data` `on` and a probe that reads `data`, every
    /// `tick`.
    fn with_data(
        on: bool,
        data: &RefCell<Probe>,
        tick: Duration,
        body: impl AsyncFnOnce(&Runs, &watch::Sender<()>, &watch::Sender<()>, &Cell<usize>),
    ) {
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            let runs = Runs::default();
            let (fires, mut rx) = watch::channel(());
            let (alerts, mut signals) = watch::channel(());
            let started = Cell::new(0);
            let watching = RefCell::new(Watch::default());
            let enabled = async || Some(on);
            let probe = async || data.borrow().clone();
            let scheduler = schedule(
                &runs,
                &mut signals,
                async || {
                    rx.mark_unchanged();
                    rx.changed().await.unwrap();
                },
                async || new_data(&watching, &enabled, &probe, tick).await,
                async || rebase(&watching, &enabled, &probe).await,
                async || {
                    let run = runs.start(None, |_| child())?;
                    started.set(started.get() + 1);
                    Ok(run)
                },
            );
            let test = async {
                settle().await;
                body(&runs, &fires, &alerts, &started).await;
                runs.shutdown().await;
            };
            tokio::select! {
                () = async { scheduler.await; std::future::pending().await } => {}
                () = test => {}
            }
        });
    }

    fn cancel_active(runs: &Runs) {
        runs.active().unwrap().cancel.cancel();
    }

    #[test]
    fn a_fire_starts_one_run_and_fires_during_a_run_only_one_more() {
        with_scheduler(async |runs, fires, _, started| {
            fires.send(()).unwrap();
            settle().await;
            assert_eq!(started.get(), 1);
            for _ in 0..3 {
                fires.send(()).unwrap();
                settle().await;
            }
            assert_eq!(started.get(), 1);
            cancel_active(runs);
            sleep(Duration::from_millis(600)).await;
            assert_eq!(started.get(), 2);
            // The three fires were one run.
            cancel_active(runs);
            sleep(Duration::from_millis(600)).await;
            assert_eq!(started.get(), 2);
        });
    }

    #[test]
    fn signals_during_a_run_are_one_run_after_it() {
        with_scheduler(async |runs, _, alerts, started| {
            alerts.send(()).unwrap();
            settle().await;
            assert_eq!(started.get(), 1);
            for _ in 0..3 {
                alerts.send(()).unwrap();
                settle().await;
            }
            assert_eq!(started.get(), 1);
            cancel_active(runs);
            sleep(Duration::from_millis(600)).await;
            assert_eq!(started.get(), 2);
            cancel_active(runs);
            sleep(Duration::from_millis(600)).await;
            assert_eq!(started.get(), 2);
        });
    }

    #[test]
    fn a_signal_and_a_fire_during_a_run_are_one_run_after_it() {
        with_scheduler(async |runs, fires, alerts, started| {
            fires.send(()).unwrap();
            settle().await;
            assert_eq!(started.get(), 1);
            alerts.send(()).unwrap();
            fires.send(()).unwrap();
            settle().await;
            cancel_active(runs);
            sleep(Duration::from_millis(600)).await;
            assert_eq!(started.get(), 2);
            cancel_active(runs);
            sleep(Duration::from_millis(600)).await;
            assert_eq!(started.get(), 2);
        });
    }

    #[test]
    fn signals_during_a_manual_run_are_one_run() {
        with_scheduler(async |runs, _, alerts, started| {
            let manual = runs.start(None, |_| child()).ok().unwrap();
            alerts.send(()).unwrap();
            settle().await;
            alerts.send(()).unwrap();
            settle().await;
            assert_eq!(started.get(), 0);
            manual.cancel.cancel();
            sleep(Duration::from_millis(600)).await;
            assert_eq!(started.get(), 1);
            cancel_active(runs);
            sleep(Duration::from_millis(600)).await;
            assert_eq!(started.get(), 1);
        });
    }

    #[test]
    fn a_single_fire_is_one_run() {
        with_scheduler(async |runs, fires, _, started| {
            fires.send(()).unwrap();
            settle().await;
            cancel_active(runs);
            sleep(Duration::from_millis(600)).await;
            assert_eq!(started.get(), 1);
        });
    }

    #[test]
    fn an_invalid_file_fires_nothing_warns_once_and_is_not_recovered() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("mallops.yaml");
        let write = |block: &str| {
            let yaml = format!(
                "version: 1\nname: p\ntriggers:\n  schedule: [\"* * * * *\"]\n\
                 blocks:\n  a:\n    use: {block}\n"
            );
            std::fs::write(&file, yaml).unwrap();
        };
        let mut clock = Clock::default();
        clock.restart(30);

        write("std/nope");
        let (wait, warning) = clock.tick(crons(&file), 30);
        assert_eq!(wait, Some(TICK));
        assert!(warning.unwrap().contains("std/nope"));
        assert_eq!(clock.tick(crons(&file), 90), (Some(TICK), None));

        write("core/noop");
        // The minute 120 fell while the file was invalid.
        assert_eq!(clock.tick(crons(&file), 150), (Some(30), None));
        assert_eq!(clock.tick(crons(&file), 180), (None, None));
    }

    #[test]
    fn the_next_fire_is_the_earliest_and_only_with_the_scheduler() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("mallops.yaml");
        let next = |schedule: &str, scheduler, now| {
            let yaml = format!(
                "version: 1\nname: p\ntriggers:\n  schedule: [{schedule}]\n\
                 blocks:\n  a:\n    use: core/noop\n"
            );
            std::fs::write(&file, yaml).unwrap();
            let report = report(&file, scheduler, now).ok().unwrap();
            serde_json::to_value(report).unwrap()["next_fire"].clone()
        };
        let two = "\"0 3 * * *\", \"30 1 * * *\"";
        assert_eq!(next(two, true, 0), "1970-01-01T01:30:00.000Z");
        // Strictly after `now`.
        assert_eq!(next(two, true, 5400), "1970-01-01T03:00:00.000Z");
        assert!(next(two, false, 0).is_null());
        assert!(next("", true, 0).is_null());

        let yaml = "version: 1\nname: p\ntriggers:\n  new_data: true\n\
                    blocks:\n  a:\n    use: core/noop\n";
        std::fs::write(&file, yaml).unwrap();
        let report = report(&file, false, 0).ok().unwrap();
        assert!(report.new_data && !report.alerts);
    }

    #[test]
    fn a_fire_waits_for_a_manual_run() {
        with_scheduler(async |runs, fires, _, started| {
            let manual = runs.start(None, |_| child()).ok().unwrap();
            fires.send(()).unwrap();
            settle().await;
            assert_eq!(started.get(), 0);
            manual.cancel.cancel();
            sleep(Duration::from_millis(600)).await;
            assert_eq!(started.get(), 1);
        });
    }

    #[test]
    fn the_scheduler_ends_without_a_run_after_shutdown() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            let runs = Runs::default();
            runs.shutdown().await;
            let started = Cell::new(0);
            let (_alerts, mut signals) = watch::channel(());
            let scheduler = schedule(
                &runs,
                &mut signals,
                async || {},
                async || {},
                async || {},
                async || {
                    let run = runs.start(None, |_| child())?;
                    started.set(1);
                    Ok(run)
                },
            );
            timeout(Duration::from_secs(5), scheduler).await.unwrap();
            assert_eq!(started.get(), 0);
        });
    }

    #[test]
    fn wait_fires_what_fell_since_from_and_sleeps_at_most_a_minute() {
        let daily = [Cron::parse("0 3 * * *").unwrap()];
        let three = 3 * 3600;
        assert_eq!(wait(&daily, 0, 10), Some(TICK));
        assert_eq!(wait(&daily, three - 30, three - 10), Some(10));
        assert_eq!(wait(&daily, three - 10, three), None);
        // A suspended machine: one fire, not one per missed day.
        assert_eq!(wait(&daily, three - 10, three + 5 * 86_400), None);
        assert_eq!(wait(&daily, three, three + 1), Some(TICK));
        assert_eq!(wait(&[], 0, 86_400), Some(TICK));
        let two = [
            Cron::parse("0 3 * * *").unwrap(),
            Cron::parse("* * * * *").unwrap(),
        ];
        assert_eq!(wait(&two, 0, 30), Some(30));
    }

    #[test]
    fn a_stable_change_is_one_run_and_the_baseline_and_no_change_are_none() {
        let tick = Duration::from_millis(50);
        let d = RefCell::new(data("x"));
        with_data(true, &d, tick, async |runs, _, _, started| {
            sleep(Duration::from_millis(400)).await;
            assert_eq!(started.get(), 0);
            let _ = d.replace(data("y"));
            sleep(Duration::from_millis(400)).await;
            assert_eq!(started.get(), 1);
            cancel_active(runs);
            sleep(Duration::from_millis(600)).await;
            assert_eq!(started.get(), 1);
        });
    }

    #[test]
    fn changes_during_a_run_are_one_run_after_it() {
        let tick = Duration::from_millis(50);
        let d = RefCell::new(data("x"));
        with_data(true, &d, tick, async |runs, _, _, started| {
            let _ = d.replace(data("y"));
            sleep(Duration::from_millis(400)).await;
            assert_eq!(started.get(), 1);
            for fp in ["z", "w", "v"] {
                let _ = d.replace(data(fp));
                sleep(Duration::from_millis(300)).await;
            }
            assert_eq!(started.get(), 1);
            cancel_active(runs);
            sleep(Duration::from_millis(600)).await;
            assert_eq!(started.get(), 2);
            // The three changes were one run.
            cancel_active(runs);
            sleep(Duration::from_millis(600)).await;
            assert_eq!(started.get(), 2);
        });
    }

    #[test]
    fn a_fire_after_a_change_is_one_run_only() {
        // Short tick so `new_data` polls several times after the run: without `rebase`, it would
        // start a second run on `"y"`.
        let d = RefCell::new(data("x"));
        with_data(
            true,
            &d,
            Duration::from_millis(50),
            async |runs, fires, _, started| {
                let _ = d.replace(data("y"));
                fires.send(()).unwrap();
                settle().await;
                assert_eq!(started.get(), 1);
                cancel_active(runs);
                sleep(Duration::from_millis(600)).await;
                assert_eq!(started.get(), 1);
            },
        );
    }

    #[test]
    fn new_data_off_never_starts_a_run() {
        let d = RefCell::new(data("x"));
        with_data(
            false,
            &d,
            Duration::from_millis(50),
            async |_, _, _, started| {
                let _ = d.replace(data("y"));
                sleep(Duration::from_millis(400)).await;
                assert_eq!(started.get(), 0);
            },
        );
    }

    /// The readings, one after the other, and whether each one is a change.
    fn observed(readings: Vec<Probe>) -> Vec<bool> {
        let mut w = Watch::default();
        readings.into_iter().map(|r| w.observe(r).0).collect()
    }

    #[test]
    fn a_change_counts_after_two_equal_readings() {
        let seen = observed(vec![data("x"), data("x"), data("y"), data("y"), data("y")]);
        assert_eq!(seen, [false, false, false, true, false]);
        // A file written in pieces: nothing until it is the same twice.
        let seen = observed(vec![data("x"), data("y"), data("z"), data("w"), data("w")]);
        assert_eq!(seen, [false, false, false, false, true]);
        // A flicker back to the old one is no change.
        let seen = observed(vec![data("x"), data("y"), data("x"), data("x")]);
        assert_eq!(seen, [false; 4]);
    }

    #[test]
    fn a_new_or_changed_key_is_a_new_baseline_and_a_gone_source_is_forgotten() {
        let other = reading(&[("a", "k2", Some("y"))]);
        let seen = observed(vec![data("x"), other.clone(), other.clone(), other]);
        assert_eq!(seen, [false; 4]);
        let seen = observed(vec![
            data("x"),
            reading(&[]),
            data("y"),
            data("y"),
            reading(&[("a", "k", Some("y")), ("b", "k", Some("1"))]),
            reading(&[("a", "k", Some("y")), ("b", "k", Some("1"))]),
        ]);
        assert_eq!(seen, [false; 6]);
    }

    #[test]
    fn an_error_keeps_the_last_good_fingerprint_and_warns_once() {
        let broken = || {
            let mut r = data("x").unwrap();
            r.get_mut("a").unwrap().fingerprint = None;
            r.get_mut("a").unwrap().error = Some("no file".to_owned());
            Ok(r)
        };
        let mut w = Watch::default();
        assert_eq!(w.observe(data("x")), (false, vec![]));
        let (changed, warns) = w.observe(broken());
        assert!(!changed);
        assert_eq!(warns.len(), 1);
        assert!(warns[0].contains("source `a`"), "{warns:?}");
        // Repeated error for the same source does not warn again.
        assert_eq!(w.observe(broken()), (false, vec![]));
        // Returning to the last good fingerprint is no change, and resets the warning.
        assert_eq!(w.observe(data("x")), (false, vec![]));
        assert_eq!(w.observe(data("x")), (false, vec![]));
        assert_eq!(w.observe(broken()).1.len(), 1);

        let seen = observed(vec![data("x"), broken(), data("y"), data("y")]);
        assert_eq!(seen, [false, false, false, true]);
        // A file missing at the start: warns once, then the first stable fingerprint is a change.
        let mut w = Watch::default();
        assert_eq!(w.observe(broken()).1.len(), 1);
        assert_eq!(w.observe(broken()), (false, vec![]));
        assert_eq!(w.observe(data("y")), (false, vec![]));
        assert_eq!(w.observe(data("y")), (true, vec![]));
    }

    #[test]
    fn a_failed_probe_is_no_change_warns_once_and_keeps_the_baseline() {
        let fail = || Err("exit 1".to_owned());
        let mut w = Watch::default();
        assert_eq!(w.observe(fail()).1.len(), 1);
        assert_eq!(w.observe(fail()), (false, vec![]));
        assert_eq!(w.observe(data("x")), (false, vec![]));
        assert_eq!(w.observe(fail()).1.len(), 1);
        assert_eq!(w.observe(fail()), (false, vec![]));
        assert_eq!(w.observe(data("x")), (false, vec![]));
        assert_eq!(w.observe(data("y")), (false, vec![]));

        let seen = observed(vec![data("x"), fail(), data("y"), data("y")]);
        assert_eq!(seen, [false, false, false, true]);
    }

    #[test]
    fn a_rebase_takes_what_a_run_is_about_to_see() {
        let mut w = Watch::default();
        assert!(!w.observe(data("x")).0);
        assert!(!w.observe(data("y")).0);
        assert!(w.rebase(data("y")).is_empty());
        assert!(!w.observe(data("y")).0);
        assert!(!w.observe(data("y")).0);
    }
}
