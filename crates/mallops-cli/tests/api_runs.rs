//! `mallops api`: start, follow and cancel runs (issue #201), by hand or on a schedule
//! (issue #206), on every OS.

#[allow(dead_code)] // only part of the shared helpers is used here
mod common;

use std::io::{BufRead as _, BufReader, Read as _, Write as _};
use std::net::TcpStream;
use std::time::Duration;

use common::{Api, WorkDir, ok, run_cli, spawn_api, stderr};
use insta::assert_snapshot;
use serde_json::{Value, json};

const TOKEN: &str = "tok-201";

const BLOCKS: &str = "blocks:\n  hello:\n    use: core/noop\n  world:\n    use: core/noop\n    in: { in: hello.out }\n";

/// `mallops api --allow-write` on the `mallops.yaml` of `wd`.
fn spawn(wd: &WorkDir) -> Api {
    let args = ["--token-secret", "API_TOKEN", "--allow-write"];
    spawn_api(wd, &args, &[("MALLOPS_SECRET_API_TOKEN", TOKEN)])
}

impl Api {
    /// Status and unread body of a request. HTTP/1.0: the body is not chunked and ends with the
    /// connection.
    fn open(&self, method: &str, path: &str, body: &str) -> (u16, BufReader<TcpStream>) {
        let mut s = TcpStream::connect(&self.addr).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(60))).unwrap();
        write!(
            s,
            "{method} {path} HTTP/1.0\r\nHost: {}\r\nAuthorization: Bearer {TOKEN}\r\n\
             Content-Length: {}\r\n\r\n{body}",
            self.addr,
            body.len()
        )
        .unwrap();
        let mut r = BufReader::new(s);
        let mut head = String::new();
        while !head.ends_with("\r\n\r\n") {
            assert_ne!(r.read_line(&mut head).unwrap(), 0, "{head}");
        }
        (head.split(' ').nth(1).unwrap().parse().unwrap(), r)
    }

    fn json(&self, method: &str, path: &str, body: &str) -> (u16, Value) {
        let (status, mut r) = self.open(method, path, body);
        let mut text = String::new();
        r.read_to_string(&mut text).unwrap();
        let v = serde_json::from_str(&text).unwrap_or_else(|_| panic!("{text}"));
        (status, v)
    }

    /// `(status, error code)` of a failing request.
    fn error(&self, method: &str, path: &str, body: &str) -> (u16, String) {
        let (status, v) = self.json(method, path, body);
        (status, v["error"]["code"].as_str().unwrap().to_owned())
    }

    /// Starts a run and returns its id.
    fn start(&self, body: &str) -> String {
        let (status, v) = self.json("POST", "/v1/runs", body);
        assert_eq!(status, 202, "{v}");
        v["id"].as_str().unwrap().to_owned()
    }

    fn events(&self, id: &str) -> Events {
        let (status, r) = self.open("GET", &format!("/v1/runs/{id}/events"), "");
        assert_eq!(status, 200);
        Events(r)
    }
}

/// `(event, data)` of a Server-Sent Events body until the server ends it.
struct Events(BufReader<TcpStream>);

impl Iterator for Events {
    type Item = (String, Value);

    fn next(&mut self) -> Option<Self::Item> {
        let (mut event, mut data) = (String::new(), None);
        loop {
            let mut line = String::new();
            if self.0.read_line(&mut line).unwrap() == 0 {
                return None;
            }
            if let Some(v) = line.strip_prefix("event: ") {
                event = v.trim().to_owned();
            } else if let Some(v) = line.strip_prefix("data: ") {
                data = Some(serde_json::from_str(v).unwrap());
            } else if let (true, Some(data)) = (line.trim().is_empty(), data.take()) {
                return Some((event, data));
            }
        }
    }
}

/// The events without the log lines, one per line.
fn progress(events: &[(String, Value)]) -> String {
    let lines = events.iter().filter(|(e, _)| e != "log");
    lines.map(|(e, d)| format!("{e} {d}\n")).collect()
}

/// The lines the run printed on `stream`.
fn log(events: &[(String, Value)], stream: &str) -> String {
    let lines = events
        .iter()
        .filter(|(e, d)| e == "log" && d["stream"] == stream);
    lines
        .map(|(_, d)| format!("{}\n", d["line"].as_str().unwrap()))
        .collect()
}

#[test]
fn a_run_streams_its_events_until_finished_and_is_listed() {
    for lineage in ["json", "sqlite"] {
        let wd = WorkDir::new();
        let yaml = format!("version: 1\nname: p\nlineage:\n  - sink: {lineage}\n{BLOCKS}");
        wd.write("mallops.yaml", &yaml);
        let api = spawn(&wd);
        let id = api.start("");
        let live: Vec<_> = api.events(&id).collect();
        assert_snapshot!("api_run_events", progress(&live));
        let summary = format!("run {id}: 2 executed, 0 cached");
        assert!(log(&live, "stdout").contains(&summary), "{live:?}");
        // The run is over: the same stream again, and nothing to cancel.
        assert_eq!(api.events(&id).collect::<Vec<_>>(), live);
        let cancel = format!("/v1/runs/{id}/cancel");
        let code = api.error("POST", &cancel, "");
        assert_eq!(code, (409, "run_not_active".into()));

        let (status, runs) = api.json("GET", "/v1/runs", "");
        assert_eq!(status, 200);
        assert_eq!(
            (&runs[0]["run"], &runs[0]["status"]),
            (&json!(id), &json!("succeeded"))
        );

        // The next run is accepted at once, with the flags of the body.
        let id = api.start(r#"{"jobs": 1, "no_cache": true}"#);
        let events: Vec<_> = api.events(&id).collect();
        assert!(
            log(&events, "stdout").contains("2 executed, 0 cached"),
            "{events:?}"
        );
    }
}

#[test]
fn without_a_readable_sink_only_status_and_logs_and_a_failure_is_reported() {
    let wd = WorkDir::new();
    wd.write(
        "mallops.yaml",
        "version: 1\nname: p\nlineage: off\nblocks:\n  bad: { use: core/noop, with: { fail: boom } }\n",
    );
    let api = spawn(&wd);
    let id = api.start("{}");
    let events: Vec<_> = api.events(&id).collect();
    assert_eq!(
        progress(&events),
        "status {\"status\":\"running\"}\nfinished {\"exit_code\":1,\"status\":\"failed\"}\n"
    );
    assert!(log(&events, "stdout").contains("boom"), "{events:?}");
    let stderr = log(&events, "stderr");
    assert!(stderr.contains("error: run failed"), "{events:?}");
}

#[test]
fn unknown_runs_are_404_and_bad_bodies_400() {
    let wd = WorkDir::new();
    wd.write("mallops.yaml", &format!("version: 1\nname: p\n{BLOCKS}"));
    // A run this API process did not start.
    ok(&wd, &["run"]);
    let api = spawn(&wd);
    let (_, runs) = api.json("GET", "/v1/runs", "");
    for id in [runs[0]["run"].as_str().unwrap(), "x"] {
        for (method, what) in [("GET", "events"), ("POST", "cancel")] {
            let code = api.error(method, &format!("/v1/runs/{id}/{what}"), "");
            assert_eq!(code, (404, "run_not_found".into()));
        }
    }
    for body in ["[", r#"{"job": 1}"#, r#"{"jobs": -1}"#] {
        let code = api.error("POST", "/v1/runs", body);
        assert_eq!(code, (400, "invalid_body".into()), "{body}");
    }
}

/// Not a test: the slow program of [`slow_pipeline`], this test binary being the one program
/// that exists on every OS.
#[test]
#[ignore = "helper process"]
fn child_sleep() {
    std::thread::sleep(Duration::from_secs(60));
}

/// A pipeline whose only node `slow` runs for a minute.
fn slow_pipeline(wd: &WorkDir) {
    let exe = std::env::current_exe().unwrap();
    let command = json!([exe, "--exact", "child_sleep", "--ignored"]);
    wd.write(
        "mallops.yaml",
        &format!(
            "version: 1\nname: slow\nblocks:\n  slow:\n    use: std/external\n    with:\n      \
             command: {command}\n      inputs: {{}}\n      outputs: {{ model: model }}\n"
        ),
    );
}

/// Starts a run of [`slow_pipeline`] and follows it until `slow` is running.
fn start_slow(api: &Api) -> (String, Events) {
    let id = api.start("");
    let mut events = api.events(&id);
    let running = ("node".into(), json!({"node": "slow", "status": "running"}));
    assert!(events.any(|e| e == running), "ended before `slow` started");
    (id, events)
}

#[test]
fn a_second_start_is_409_and_cancel_ends_the_run_as_cancelled() {
    let wd = WorkDir::new();
    slow_pipeline(&wd);
    let api = spawn(&wd);
    let (id, events) = start_slow(&api);

    let code = api.error("POST", "/v1/runs", "");
    assert_eq!(code, (409, "run_active".into()));

    let (status, v) = api.json("POST", &format!("/v1/runs/{id}/cancel"), "");
    assert_eq!((status, v), (202, json!({ "id": id })));
    // Exit code 1: the run cancelled itself, it was not killed.
    assert_eq!(
        progress(&events.collect::<Vec<_>>()),
        "node {\"node\":\"slow\",\"status\":\"cancelled\"}\n\
         finished {\"exit_code\":1,\"status\":\"cancelled\"}\n"
    );
    let (_, run) = api.json("GET", &format!("/v1/runs/{id}"), "");
    assert_eq!(run["status"], "cancelled");
}

/// Whether the only run of `wd` ended as cancelled: written by the run itself, after its blocks
/// (and their processes) stopped.
fn cancelled(wd: &WorkDir) -> bool {
    let runs = ok(wd, &["runs", "list", "--json"]);
    serde_json::from_str::<Value>(&runs).unwrap()[0]["status"] == "cancelled"
}

/// A killed API closes the run's stdin: the run is not left behind.
#[test]
fn the_active_run_is_cancelled_when_the_api_is_killed() {
    let wd = WorkDir::new();
    slow_pipeline(&wd);
    let mut api = spawn(&wd);
    let _events = start_slow(&api);
    api.child.kill().unwrap();
    api.child.wait().unwrap();
    assert!(common::wait_until(Duration::from_secs(20), || cancelled(
        &wd
    )));
}

#[cfg(unix)]
#[test]
fn sigterm_cancels_the_active_run_and_waits_for_it() {
    let wd = WorkDir::new();
    slow_pipeline(&wd);
    let mut api = spawn(&wd);
    let (_, events) = start_slow(&api);
    let pid = api.child.id().to_string();
    let kill = std::process::Command::new("kill")
        .args(["-TERM", &pid])
        .status();
    assert!(kill.unwrap().success());
    assert!(api.child.wait().unwrap().success());
    assert!(cancelled(&wd), "the API did not wait for the run");
    assert_eq!(events.last().unwrap().1["status"], "cancelled");
}

/// A pipeline with `triggers.schedule`.
fn scheduled(wd: &WorkDir, cron: &str) {
    let yaml = format!("version: 1\nname: p\ntriggers:\n  schedule: [\"{cron}\"]\n{BLOCKS}");
    wd.write("mallops.yaml", &yaml);
}

/// `mallops api --triggers`, without `--allow-write`.
fn spawn_scheduler(wd: &WorkDir) -> Api {
    let args = ["--token-secret", "API_TOKEN", "--triggers"];
    spawn_api(wd, &args, &[("MALLOPS_SECRET_API_TOKEN", TOKEN)])
}

#[test]
fn a_second_scheduler_of_the_same_pipeline_fails_at_startup() {
    let wd = WorkDir::new();
    scheduled(&wd, "0 3 * * *");
    let first = spawn_scheduler(&wd);
    let (status, v) = first.json("POST", "/v1/runs", "");
    assert_eq!(status, 403, "{v}");
    assert_eq!(v["error"]["code"], "write_disabled", "{v}");
    let mut second = std::process::Command::new(common::BIN)
        .args(["api", "--port", "0", "--triggers"])
        .current_dir(wd.path())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    let ended = common::wait_until(Duration::from_secs(10), || {
        second.try_wait().unwrap().is_some()
    });
    let _ = second.kill();
    let out = second.wait_with_output().unwrap();
    assert!(ended, "the second scheduler did not fail");
    assert!(!out.status.success());
    let err = stderr(&out);
    assert!(err.contains("another `mallops api --triggers`"), "{err}");
    // Without the flag it is just another API, and the lock ends with its process.
    drop(spawn(&wd));
    drop(first);
    drop(spawn_scheduler(&wd));
}

#[test]
fn a_scheduler_does_not_create_a_store_named_after_an_unset_variable() {
    let wd = WorkDir::new();
    let yaml = format!(
        "version: 1\nname: p\nstore:\n  kind: local\n  path: \"${{env:MALLOPS_UNSET_STORE}}\"\n{BLOCKS}"
    );
    wd.write("mallops.yaml", &yaml);
    let out = run_cli(wd.path(), &["api", "--port", "0", "--triggers"]);
    assert!(!out.status.success());
    let err = stderr(&out);
    assert!(err.contains("not set"), "{err}");
    assert!(!wd.path().join("${env:MALLOPS_UNSET_STORE}").exists());
}

#[test]
fn a_schedule_without_the_flag_is_a_warning() {
    let wd = WorkDir::new();
    scheduled(&wd, "0 3 * * *");
    let mut api = spawn(&wd);
    api.child.kill().unwrap();
    let mut err = String::new();
    let mut pipe = api.child.stderr.take().unwrap();
    pipe.read_to_string(&mut err).unwrap();
    assert!(err.contains("ignored without `--triggers`"), "{err}");
}

#[test]
fn alerts_without_the_flag_are_a_warning() {
    let wd = WorkDir::new();
    alerting(&wd);
    let mut api = spawn(&wd);
    api.child.kill().unwrap();
    let mut err = String::new();
    let mut pipe = api.child.stderr.take().unwrap();
    pipe.read_to_string(&mut err).unwrap();
    assert!(err.contains("ignored without `--triggers`"), "{err}");
}

#[test]
fn new_data_without_the_flag_is_a_warning() {
    let wd = WorkDir::new();
    let yaml = format!("version: 1\nname: p\ntriggers:\n  new_data: true\n{BLOCKS}");
    wd.write("mallops.yaml", &yaml);
    let mut api = spawn(&wd);
    api.child.kill().unwrap();
    let mut err = String::new();
    let mut pipe = api.child.stderr.take().unwrap();
    pipe.read_to_string(&mut err).unwrap();
    assert!(err.contains("ignored without `--triggers`"), "{err}");
}

#[test]
fn triggers_report_follows_the_file_and_the_flag() {
    let wd = WorkDir::new();
    // Far from now: the scheduler must not start a run during the test.
    let file = |triggers: &str| {
        wd.write(
            "mallops.yaml",
            &format!("version: 1\nname: p\n{triggers}{BLOCKS}"),
        );
    };
    file("");
    let on = spawn_scheduler(&wd);
    let off = spawn(&wd);
    let get = |api: &Api| api.json("GET", "/v1/triggers", "");
    let none = |scheduler: bool| {
        json!({ "scheduler": scheduler, "schedule": [], "alerts": false, "new_data": false,
            "next_fire": null })
    };
    assert_eq!(get(&on), (200, none(true)));
    assert_eq!(get(&off), (200, none(false)));

    // An edit is seen by the next request.
    file("triggers:\n  schedule: [\"0 0 29 2 *\"]\n  alerts: true\n");
    let (status, v) = get(&on);
    assert_eq!(status, 200, "{v}");
    assert_eq!(v["schedule"], json!(["0 0 29 2 *"]));
    assert_eq!(
        (&v["alerts"], &v["new_data"]),
        (&json!(true), &json!(false))
    );
    let next = v["next_fire"].as_str().unwrap();
    assert!(next.ends_with("-02-29T00:00:00.000Z"), "{next}");
    let (_, v) = get(&off);
    assert_eq!(v["schedule"], json!(["0 0 29 2 *"]));
    assert_eq!(v["next_fire"], Value::Null, "{v}");

    // An invalid cron, then an invalid DAG.
    for (yaml, what) in [
        (
            format!("version: 1\nname: p\ntriggers:\n  schedule: [\"nope\"]\n{BLOCKS}"),
            "triggers.schedule[0]",
        ),
        (
            "version: 1\nname: p\nblocks:\n  a:\n    use: core/noop\n    in: { in: gone.out }\n"
                .to_owned(),
            "gone",
        ),
    ] {
        wd.write("mallops.yaml", &yaml);
        for api in [&on, &off] {
            let (status, v) = get(api);
            assert_eq!(status, 422, "{v}");
            assert_eq!(v["error"]["code"], "pipeline_invalid", "{v}");
            assert!(v["error"]["details"].to_string().contains(what), "{v}");
        }
    }

    // On Windows the scheduler may hold the file open while it reads it.
    drop(on);
    std::fs::remove_file(wd.path().join("mallops.yaml")).unwrap();
    let (status, v) = get(&off);
    assert_eq!(status, 404, "{v}");
    assert_eq!(v["error"]["code"], "pipeline_not_found", "{v}");
}

/// Waits for the next minute of the wall clock: run it by hand (`--ignored`).
#[test]
#[ignore = "takes up to a minute"]
fn a_scheduled_run_starts_on_the_next_minute() {
    let wd = WorkDir::new();
    scheduled(&wd, "* * * * *");
    let api = spawn_scheduler(&wd);
    assert!(common::wait_until(Duration::from_secs(90), || {
        let (_, runs) = api.json("GET", "/v1/runs", "");
        runs[0]["status"] == "succeeded"
    }));
}

/// A change of a CSV starts one run: run it by hand (`--ignored`).
#[test]
#[ignore = "takes minutes"]
fn new_data_starts_one_run_when_a_csv_changes() {
    let wd = WorkDir::new();
    wd.write("d.csv", "a,y\n1,0\n2,1\n");
    let yaml = "version: 1\nname: p\ntriggers:\n  new_data: true\nblocks:\n  raw: { use: std/ingest.csv, with: { path: d.csv } }\n";
    wd.write("mallops.yaml", yaml);
    let api = spawn_scheduler(&wd);
    // The first probe is the baseline: no run.
    std::thread::sleep(Duration::from_secs(5));
    assert_eq!(run_rows(&api).len(), 0);
    wd.write("d.csv", "a,y\n1,0\n2,1\n3,0\n");
    assert!(common::wait_until(Duration::from_secs(200), || {
        run_rows(&api)
            .first()
            .is_some_and(|r| r["status"] == "succeeded")
    }));
    std::thread::sleep(Duration::from_secs(130));
    assert_eq!(run_rows(&api).len(), 1);
}

#[test]
fn new_data_scheduler_probes_sources_at_startup() {
    let wd = WorkDir::new();
    wd.write("d.csv", "a,y\n1,0\n");
    let yaml = "version: 1\nname: p\ntriggers:\n  new_data: true\nblocks:\n  \
        a_raw: { use: std/ingest.csv, with: { path: d.csv } }\n  \
        z_off: { use: std/ingest.csv, cache: false, with: { path: d.csv } }\n";
    wd.write("mallops.yaml", yaml);
    let mut api = spawn_scheduler(&wd);
    let pipe = api.child.stderr.take().unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let mut reader = BufReader::new(pipe);
        loop {
            let mut line = String::new();
            match reader.read_line(&mut line) {
                Ok(0) | Err(_) => break,
                Ok(_) => {
                    if tx.send(line).is_err() {
                        break;
                    }
                }
            }
        }
    });
    let mut seen = String::new();
    let deadline = std::time::Instant::now() + Duration::from_secs(15);
    while let Some(rem) = deadline.checked_duration_since(std::time::Instant::now()) {
        let Ok(line) = rx.recv_timeout(rem) else {
            break;
        };
        seen.push_str(&line);
        if seen.contains("source `z_off`: cache disabled") {
            break;
        }
    }
    assert!(
        seen.contains("source `z_off`: cache disabled"),
        "expected warning from real __probe-sources, stderr: {seen:?}"
    );
    assert!(
        !seen.contains("the probe failed") && !seen.contains("source `a_raw`"),
        "unexpected probe error: {seen:?}"
    );
    assert!(run_rows(&api).is_empty());
}

/// A pipeline with `triggers.alerts`.
fn alerting(wd: &WorkDir) {
    let yaml = format!("version: 1\nname: p\ntriggers:\n  alerts: true\n{BLOCKS}");
    wd.write("mallops.yaml", &yaml);
}

/// The runs listed by the API.
fn run_rows(api: &Api) -> Vec<Value> {
    api.json("GET", "/v1/runs", "")
        .1
        .as_array()
        .unwrap()
        .clone()
}

#[test]
fn an_alert_starts_one_run_without_allow_write() {
    let wd = WorkDir::new();
    alerting(&wd);
    let api = spawn_scheduler(&wd);
    let (status, v) = api.json("POST", "/v1/triggers/alert", r#"{"status":"firing"}"#);
    assert_eq!((status, v), (202, json!({ "signalled": true })));
    assert!(common::wait_until(Duration::from_secs(60), || {
        run_rows(&api)
            .first()
            .is_some_and(|r| r["status"] == "succeeded")
    }));
    std::thread::sleep(Duration::from_millis(1500));
    assert_eq!(run_rows(&api).len(), 1);
}

#[test]
fn alerts_during_a_run_start_one_run_after_it() {
    let wd = WorkDir::new();
    slow_pipeline(&wd);
    let yaml = std::fs::read_to_string(wd.path().join("mallops.yaml")).unwrap();
    wd.write(
        "mallops.yaml",
        &yaml.replace("blocks:", "triggers:\n  alerts: true\nblocks:"),
    );
    let args = ["--token-secret", "API_TOKEN", "--allow-write", "--triggers"];
    let api = spawn_api(&wd, &args, &[("MALLOPS_SECRET_API_TOKEN", TOKEN)]);
    let (id, _events) = start_slow(&api);
    for _ in 0..2 {
        let (status, v) = api.json("POST", "/v1/triggers/alert", "");
        assert_eq!((status, v), (202, json!({ "signalled": true })));
    }
    assert_eq!(
        api.json("POST", &format!("/v1/runs/{id}/cancel"), "").0,
        202
    );
    assert!(common::wait_until(Duration::from_secs(60), || {
        run_rows(&api).len() == 2
    }));
    // The run after the alerts is slow too: cancelling it must not start a third one.
    let second = run_rows(&api)
        .iter()
        .map(|r| r["run"].as_str().unwrap().to_owned())
        .find(|r| *r != id)
        .unwrap();
    assert_eq!(
        api.json("POST", &format!("/v1/runs/{second}/cancel"), "").0,
        202
    );
    std::thread::sleep(Duration::from_millis(1500));
    assert_eq!(run_rows(&api).len(), 2);
}

#[test]
fn a_resolved_alert_starts_nothing() {
    let wd = WorkDir::new();
    alerting(&wd);
    let api = spawn_scheduler(&wd);
    let (status, v) = api.json("POST", "/v1/triggers/alert", r#"{"status":"resolved"}"#);
    assert_eq!((status, v), (202, json!({ "signalled": false })));
    std::thread::sleep(Duration::from_millis(1500));
    assert!(run_rows(&api).is_empty());
}

#[test]
fn alerts_are_404_without_the_flag_or_the_key() {
    let wd = WorkDir::new();
    alerting(&wd);
    let api = spawn(&wd);
    let code = api.error("POST", "/v1/triggers/alert", "");
    assert_eq!(code, (404, "triggers_off".into()));

    scheduled(&wd, "@daily");
    let api = spawn_scheduler(&wd);
    let code = api.error("POST", "/v1/triggers/alert", "");
    assert_eq!(code, (404, "triggers_off".into()));
}

#[test]
fn an_alert_with_an_invalid_file_is_422() {
    let wd = WorkDir::new();
    alerting(&wd);
    let api = spawn_scheduler(&wd);
    wd.write("mallops.yaml", "version: 1\nname: p\nnope: 1\nblocks: {}\n");
    let code = api.error("POST", "/v1/triggers/alert", "");
    assert_eq!(code, (422, "pipeline_invalid".into()));
}
