//! The scheduler of `mallops api --triggers` (ADR-0015 D2–D4): one task that waits for the next
//! fire of `triggers.schedule` or for an alert signal (`POST /v1/triggers/alert`), waits for the
//! active run, starts one run and starts over. Fires and signals during a run are therefore
//! coalesced into one run after it.

use std::fs::File;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use super::runs::{ApiRun, Runs, StartBody, start_run};
use super::{Api, ApiError, blocking, env_lookup, load_config, read_pipeline};
use crate::cron::Cron;
use crate::load_str;
use crate::run::{
    StoreKind, base_dir, check_backends, lock_file_name, open_store, parse_store_kind,
    try_lock_file,
};
use anyhow::Context as _;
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

/// Without `--triggers`: says that the schedule of the file is not used.
pub(super) fn warn_unused(file: &Path) {
    let scheduled = load_config(file, true)
        .ok()
        .and_then(|c| c.triggers)
        .is_some_and(|t| !t.schedule.is_empty() || t.alerts);
    if scheduled {
        eprintln!("warning: `triggers:` is ignored without `--triggers`: nothing starts by itself");
    }
}

/// Runs the scheduler until the API shuts down.
pub(super) async fn run(api: &Api, signals: &mut watch::Receiver<()>) {
    let mut clock = Clock::default();
    schedule(
        &api.runs,
        signals,
        async || next_fire(&api.file, &mut clock).await,
        async || start_run(api, StartBody::default(), true).await,
    )
    .await;
}

/// ADR-0015 D3: `fire` returns at the next fire counted from its call, `signals` changes at each
/// alert, `start` starts a run. Signals during a run are one run after it.
async fn schedule(
    runs: &Runs,
    signals: &mut watch::Receiver<()>,
    mut fire: impl AsyncFnMut(),
    mut start: impl AsyncFnMut() -> Result<Arc<ApiRun>, ApiError>,
) {
    loop {
        tokio::select! {
            () = fire() => {}
            () = async {
                if signals.changed().await.is_err() {
                    std::future::pending::<()>().await;
                }
            } => {}
        }
        loop {
            runs.idle().await;
            // What arrived up to here is what this run answers.
            signals.mark_unchanged();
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
    use std::cell::Cell;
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

    /// Runs `body` next to a scheduler whose fires are sent on the channel, and counts its runs.
    /// Like the clock, a fire is only seen if the scheduler is waiting for it.
    fn with_scheduler(
        body: impl AsyncFnOnce(&Runs, &watch::Sender<()>, &watch::Sender<()>, &Cell<usize>),
    ) {
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            let runs = Runs::default();
            let (fires, mut rx) = watch::channel(());
            let (alerts, mut signals) = watch::channel(());
            let started = Cell::new(0);
            let scheduler = schedule(
                &runs,
                &mut signals,
                async || {
                    rx.mark_unchanged();
                    rx.changed().await.unwrap();
                },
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
}
