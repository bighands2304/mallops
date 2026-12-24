//! The scheduler of `mallops api --triggers` (ADR-0015 D2–D4): one task that waits for the next
//! fire of `triggers.schedule`, waits for the active run, starts one run and starts over. Fires
//! during a run are therefore coalesced into one run after it.

use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::Context as _;
use mallops_core::CancelSource;

use super::runs::{ApiRun, Runs, StartBody, start_run};
use super::{Api, ApiError, blocking, load_config};
use crate::cron::Cron;
use crate::run::{
    StoreKind, base_dir, check_backends, lock_file_name, lock_pipeline, open_store,
    parse_store_kind,
};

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
    let base = base_dir(file);
    // Creates the store directory, which a pipeline that never ran does not have.
    open_store(base, &cfg)?;
    let path = base
        .join(&cfg.store.path)
        .join(lock_file_name("triggers", &cfg.name));
    let busy = format!(
        "another `mallops api --triggers` is scheduling pipeline `{}`",
        cfg.name
    );
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .context("cannot start tokio runtime")?;
    rt.block_on(lock_pipeline(
        &path,
        &busy,
        false,
        &CancelSource::new().token(),
    ))
}

/// Without `--triggers`: says that the schedule of the file is not used.
pub(super) fn warn_unused(file: &Path) {
    let scheduled = load_config(file, true)
        .ok()
        .and_then(|c| c.triggers)
        .is_some_and(|t| !t.schedule.is_empty());
    if scheduled {
        eprintln!("warning: `triggers:` is ignored without `--triggers`: nothing starts by itself");
    }
}

/// Runs the scheduler until the API shuts down.
pub(super) async fn run(api: &Api) {
    let mut clock = Clock {
        file: api.file.clone(),
        warned: false,
    };
    schedule(
        &api.runs,
        async || clock.next_fire().await,
        async || start_run(api, StartBody::default(), true).await,
    )
    .await;
}

/// ADR-0015 D3: `fire` returns at the next fire counted from its call, `start` starts a run.
async fn schedule(
    runs: &Runs,
    mut fire: impl AsyncFnMut(),
    mut start: impl AsyncFnMut() -> Result<Arc<ApiRun>, ApiError>,
) {
    loop {
        fire().await;
        let run = loop {
            runs.idle().await;
            match start().await {
                Ok(run) => break Some(run),
                // A manual run got in first.
                Err(e) if e.code == "run_active" => {}
                Err(e) if e.code == "shutting_down" => return,
                Err(e) => {
                    eprintln!("trigger: {}", e.message);
                    break None;
                }
            }
        };
        if let Some(run) = run {
            eprintln!("trigger: run {} started", run.id);
            // Apart, so that the fires during the run are seen.
            tokio::spawn(async move {
                let status = run.ended().await;
                eprintln!("trigger: run {} {status}", run.id);
            });
        }
    }
}

/// The wall clock and the schedule of the file.
struct Clock {
    file: PathBuf,
    /// The invalid file was already reported.
    warned: bool,
}

impl Clock {
    /// Returns at the first fire after this call.
    async fn next_fire(&mut self) {
        let mut from = now();
        loop {
            let file = self.file.clone();
            let crons = blocking(move || crons(&file)).await.and_then(|r| r);
            let crons = match crons {
                Ok(c) => {
                    self.warned = false;
                    c
                }
                Err(e) => {
                    if !self.warned {
                        eprintln!("warning: trigger: nothing fires: {}", e.message);
                        self.warned = true;
                    }
                    Vec::new()
                }
            };
            let t = now();
            let Some(wait) = wait(&crons, from, t) else {
                return;
            };
            // What was due while the file was invalid or had another schedule is not recovered.
            from = t;
            tokio::time::sleep(Duration::from_secs(wait)).await;
        }
    }
}

/// The schedule of `file`, validated like `mallops validate` does.
fn crons(file: &Path) -> Result<Vec<Cron>, ApiError> {
    let cfg = load_config(file, true)?;
    let invalid = |e: String| ApiError::internal(e);
    check_backends(&cfg).map_err(|e| invalid(format!("{e:#}")))?;
    let schedule = cfg.triggers.iter().flat_map(|t| &t.schedule);
    schedule.map(|e| Cron::parse(e).map_err(invalid)).collect()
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
    fn with_scheduler(body: impl AsyncFnOnce(&Runs, &watch::Sender<()>, &Cell<usize>)) {
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            let runs = Runs::default();
            let (fires, mut rx) = watch::channel(());
            let started = Cell::new(0);
            let scheduler = schedule(
                &runs,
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
                body(&runs, &fires, &started).await;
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
        with_scheduler(async |runs, fires, started| {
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
        });
    }

    #[test]
    fn a_fire_waits_for_a_manual_run() {
        with_scheduler(async |runs, fires, started| {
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
            let scheduler = schedule(
                &runs,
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
