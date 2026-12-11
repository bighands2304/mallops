//! Acceptance tests of `SqliteSink` (#109): conformance, concurrent writers, schema guard, anti-leak.

#![cfg(feature = "lineage-sqlite")]

use std::path::{Path, PathBuf};
use std::sync::Arc;

use mallops_core::lineage::conformance::check_sink;
use mallops_core::*;
use mallops_std::SqliteSink;
use rusqlite::Connection;
use serde_json::{Value, json};

const SECRET: &str = "s3cr3t-T0KEN-4f9a1c";

/// `{"v":1,"run":…,"events":[body… ORDER BY id]}` of `run`, like `lineage.json`.
fn read_back(path: &Path, run: RunId) -> Option<Value> {
    let c = Connection::open(path).unwrap();
    let mut stmt = c
        .prepare("SELECT body FROM events WHERE run = ?1 ORDER BY id")
        .unwrap();
    let events: Vec<Value> = stmt
        .query_map([run.to_string()], |r| r.get::<_, String>(0))
        .unwrap()
        .map(|b| serde_json::from_str(&b.unwrap()).unwrap())
        .collect();
    Some(json!({ "v": 1, "run": run.to_string(), "events": events }))
}

#[tokio::test]
async fn sqlite_sink_conforms() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("lineage.db");
    let sink = SqliteSink::open(&path).unwrap();
    check_sink(&sink, |run| {
        let doc = read_back(&path, run);
        async move { doc }
    })
    .await;
}

/// Pipeline with `n` independent nodes, each producing one artifact.
fn pipeline(n: usize) -> ValidatedPipeline {
    let mut reg = BlockRegistry::new();
    let spec = BlockSpec::new("t/auth", "1", Stage::Custom)
        .with_output(Port::new("out", ArtifactKind::Blob));
    reg.register(Arc::new(SecretBlock(spec))).unwrap();
    let mut builder = PipelineBuilder::new("p");
    for i in 0..n {
        builder
            .block(format!("n{i}"), "t/auth".parse().unwrap())
            .with(json!({ "token": "${secret:TOKEN}" }));
    }
    builder.build(&reg).unwrap()
}

fn runtime(sink: Arc<SqliteSink>) -> Runtime {
    let mut cfg = RuntimeConfig::new(Arc::new(MemoryStore::new()));
    cfg.no_cache = true;
    cfg.lineage = vec![sink];
    cfg.secret_provider = Arc::new(MemorySecretProvider::default().with_secret("TOKEN", SECRET));
    Runtime::new(cfg)
}

#[tokio::test(flavor = "multi_thread")]
async fn concurrent_opens_and_interleaved_runs_are_consistent() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("lineage.db");
    let opens: Vec<_> = (0..2)
        .map(|_| {
            let p = path.clone();
            std::thread::spawn(move || SqliteSink::open(&p).unwrap())
        })
        .collect();
    let sinks: Vec<Arc<SqliteSink>> = opens
        .into_iter()
        .map(|h| Arc::new(h.join().unwrap()))
        .collect();

    let pipe = Arc::new(pipeline(5));
    let tasks: Vec<_> = sinks
        .into_iter()
        .map(|sink| {
            let pipe = Arc::clone(&pipe);
            tokio::spawn(async move { runtime(sink).run(&pipe).await.unwrap() })
        })
        .collect();
    let mut runs = Vec::new();
    for t in tasks {
        let summary = t.await.unwrap();
        assert!(summary.is_success());
        runs.push(summary.run_id.to_string());
    }

    let c = Connection::open(&path).unwrap();
    for run in &runs {
        // run_started + 5 x (block_started, artifact_produced, block_finished) + run_finished
        let (events, status, started_at, artifacts): (i64, String, String, i64) = c
            .query_row(
                "SELECT (SELECT count(*) FROM events WHERE run = ?1), status, started_at, \
                 (SELECT count(*) FROM artifacts WHERE run = ?1) FROM runs WHERE run = ?1",
                [run],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .unwrap();
        assert_eq!(events, 17);
        assert_eq!(status, "succeeded");
        assert!(started_at.ends_with('Z'), "{started_at}");
        assert_eq!(artifacts, 5);
    }
    let rows: i64 = c
        .query_row("SELECT count(*) FROM runs", [], |r| r.get(0))
        .unwrap();
    assert_eq!(rows, 2);
}

#[test]
fn newer_schema_is_rejected_and_reopen_is_idempotent() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("lineage.db");
    drop(SqliteSink::open(&path).unwrap());
    drop(SqliteSink::open(&path).unwrap());

    Connection::open(&path)
        .unwrap()
        .execute_batch("PRAGMA user_version=2")
        .unwrap();
    let err = SqliteSink::open(&path).unwrap_err();
    assert!(matches!(err, Error::Config(_)), "{err:?}");
    assert!(err.to_string().contains("v2"), "{err}");
}

#[test]
fn missing_parent_directory_is_an_error() {
    let dir = tempfile::tempdir().unwrap();
    assert!(SqliteSink::open(&dir.path().join("nope/lineage.db")).is_err());
}

struct SecretBlock(BlockSpec);

impl Block for SecretBlock {
    fn spec(&self) -> &BlockSpec {
        &self.0
    }

    fn run<'a>(
        &'a self,
        ctx: &'a Context,
        _: Inputs,
    ) -> BoxFuture<'a, Result<BlockOutcome, Error>> {
        Box::pin(async move {
            let token = ctx.secret("TOKEN")?;
            let proof = Digest::hash(token.expose().as_bytes());
            let draft = OutputDraft::new(
                Manifest::new(ArtifactKind::Blob, "text"),
                DraftPayload::Bytes(format!("authorized {proof}").into_bytes()),
            );
            Ok(BlockOutcome::Produced(
                OutputDrafts::new().with("out", draft),
            ))
        })
    }
}

fn db_files_containing(dir: &Path, needle: &[u8]) -> (usize, Vec<PathBuf>) {
    let (mut scanned, mut hits) = (0, Vec::new());
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        let name = path.file_name().unwrap().to_string_lossy().into_owned();
        if !name.starts_with("lineage.db") {
            continue;
        }
        scanned += 1;
        if std::fs::read(&path)
            .unwrap()
            .windows(needle.len())
            .any(|w| w == needle)
        {
            hits.push(path);
        }
    }
    (scanned, hits)
}

#[tokio::test]
async fn lineage_anti_leak_sqlite() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("lineage.db");
    let sink = Arc::new(SqliteSink::open(&path).unwrap());
    let summary = runtime(Arc::clone(&sink)).run(&pipeline(1)).await.unwrap();
    assert!(summary.is_success(), "{:?}", summary.nodes);

    let n: i64 = Connection::open(&path)
        .unwrap()
        .query_row(
            "SELECT count(*) FROM events WHERE run = ?1",
            [summary.run_id.to_string()],
            |r| r.get(0),
        )
        .unwrap();
    assert!(n >= 4, "{n}");

    let (scanned, hits) = db_files_containing(dir.path(), SECRET.as_bytes());
    assert!(scanned > 0 && hits.is_empty(), "{hits:?}");
    drop(sink);
    let (scanned, hits) = db_files_containing(dir.path(), SECRET.as_bytes());
    assert!(scanned > 0 && hits.is_empty(), "{hits:?}");
}
