//! Hidden `mallops __probe-sources` (issue #252): fingerprints of the source nodes.

mod common;

use std::io::{Read as _, Write as _};
use std::net::TcpListener;
use std::process::Command;
use std::sync::{Arc, Mutex};

use common::{BIN, WorkDir, stderr, stdout};
use mallops_core::Digest;
use serde_json::Value;

const YAML: &str = r#"version: 1
name: probe
store:
  kind: local
  path: ./.mallops
blocks:
  raw:
    use: std/ingest.csv
    with:
      path: data.csv
  nocache:
    use: std/ingest.csv
    cache: false
    with:
      path: data.csv
  unwatched:
    use: std/external
    with:
      command: ["true"]
      inputs: {}
      outputs: { out: blob }
  missing:
    use: std/ingest.csv
    with:
      path: nope.csv
  next:
    use: core/noop
    in: { in: unwatched.out }
"#;

/// Probes `file` from `cwd`, with the temp dir (probe workdirs) set to `tmp` (`TMP` is the one
/// Windows reads first).
fn probe(cwd: &std::path::Path, file: &str, tmp: &std::path::Path) -> std::process::Output {
    Command::new(BIN)
        .current_dir(cwd)
        .env("TMPDIR", tmp)
        .env("TEMP", tmp)
        .env("TMP", tmp)
        .args(["-f", file, "__probe-sources"])
        .output()
        .unwrap()
}

#[test]
fn probe_reports_fingerprints_from_another_cwd_and_leaves_no_workdir() {
    let proj = WorkDir::new();
    let elsewhere = WorkDir::new();
    let tmp = WorkDir::new();
    proj.write("sub/data.csv", "a,b\n1,2\n");
    let yaml = proj.write("sub/mallops.yaml", YAML);

    let run = |cwd: &std::path::Path, file: &str| {
        let out = probe(cwd, file, tmp.path());
        assert!(out.status.success(), "{}", stderr(&out));
        let v: Value = serde_json::from_str(stdout(&out).trim()).unwrap();
        v["sources"].clone()
    };
    // Relative `-f sub/mallops.yaml` from a different cwd resolves relative `path: data.csv`.
    let first = run(proj.path(), "sub/mallops.yaml");
    assert_eq!(first["raw"]["error"], Value::Null);
    let fp = first["raw"]["fingerprint"].as_str().unwrap().to_string();
    assert_eq!(fp.len(), 64);
    assert_eq!(first["raw"]["key"].as_str().unwrap().len(), 64);
    // Only nodes without inputs.
    assert!(first.get("next").is_none());

    // Unchanged from yet another cwd: same fingerprint; changed CSV: another one, same key.
    assert_eq!(
        run(elsewhere.path(), yaml.to_str().unwrap())["raw"]["fingerprint"],
        fp.as_str()
    );
    proj.write("sub/data.csv", "a,b\n1,3\n");
    let third = run(proj.path(), "sub/mallops.yaml");
    assert_ne!(third["raw"]["fingerprint"], fp.as_str());
    assert_eq!(third["raw"]["key"], first["raw"]["key"]);
    assert_ne!(first["raw"]["key"], first["missing"]["key"]);
    // Toggling `cache: false` changes `key`, so re-enabling cache resets the baseline.
    assert_ne!(first["raw"]["key"], first["nocache"]["key"]);

    assert_eq!(first["nocache"]["fingerprint"], Value::Null);
    assert_eq!(first["nocache"]["error"], "cache disabled");
    assert_eq!(first["unwatched"]["fingerprint"], Value::Null);
    assert!(first["unwatched"]["error"].as_str().unwrap().len() > 5);
    assert_eq!(first["missing"]["fingerprint"], Value::Null);
    assert!(first["missing"]["error"].is_string());

    assert_eq!(std::fs::read_dir(tmp.path()).unwrap().count(), 0);

    // A leftover from a previously killed probe (fixed per-pipeline dir) is cleaned on the next run.
    let canonical = std::fs::canonicalize(&yaml).unwrap();
    let hash = Digest::hash(canonical.as_os_str().as_encoded_bytes()).to_hex();
    let leftover = tmp.path().join(format!("mallops-probe-{}", &hash[..16]));
    std::fs::create_dir_all(leftover.join("raw")).unwrap();
    std::fs::write(leftover.join("raw/source.part"), b"partial").unwrap();
    run(proj.path(), "sub/mallops.yaml");
    assert_eq!(std::fs::read_dir(tmp.path()).unwrap().count(), 0);
}

#[test]
fn probe_skips_remote_ingest_without_cache_by_etag_with_no_network() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let requests = Arc::new(Mutex::new(Vec::<String>::new()));
    let seen = Arc::clone(&requests);
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut sock) = stream else { break };
            let mut head = Vec::new();
            let mut buf = [0u8; 1024];
            while !head.windows(4).any(|w| w == b"\r\n\r\n") {
                match sock.read(&mut buf) {
                    Ok(0) | Err(_) => break,
                    Ok(n) => head.extend_from_slice(&buf[..n]),
                }
            }
            let text = String::from_utf8_lossy(&head);
            let line = text.lines().next().unwrap_or_default().to_owned();
            let is_head = line.starts_with("HEAD ");
            seen.lock().unwrap().push(line);
            let body = b"a,b\n1,2\n";
            let resp = format!(
                "HTTP/1.1 200 OK\r\nETag: \"v1\"\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            let _ = sock.write_all(resp.as_bytes());
            if !is_head {
                let _ = sock.write_all(body);
            }
        }
    });

    let proj = WorkDir::new();
    let tmp = WorkDir::new();
    let yaml = proj.write(
        "mallops.yaml",
        &format!(
            "version: 1\nname: remote\nblocks:\n\
             \x20 csv_default: {{ use: std/ingest.csv, with: {{ path: \"http://{addr}/a.csv\" }} }}\n\
             \x20 csv_content: {{ use: std/ingest.csv, with: {{ path: \"http://{addr}/b.csv\", cache_by: content }} }}\n\
             \x20 pq_default: {{ use: std/ingest.parquet, with: {{ path: \"http://{addr}/c.parquet\" }} }}\n\
             \x20 pq_content: {{ use: std/ingest.parquet, with: {{ path: \"http://{addr}/d.parquet\", cache_by: content }} }}\n"
        ),
    );
    let out = probe(proj.path(), yaml.to_str().unwrap(), tmp.path());
    assert!(out.status.success(), "{}", stderr(&out));
    let v: Value = serde_json::from_str(stdout(&out).trim()).unwrap();
    for name in ["csv_default", "csv_content", "pq_default", "pq_content"] {
        assert_eq!(v["sources"][name]["fingerprint"], Value::Null, "{name}");
        let err = v["sources"][name]["error"].as_str().unwrap_or_default();
        assert!(err.contains("cache_by: etag"), "{name}: {err}");
    }
    assert!(
        requests.lock().unwrap().is_empty(),
        "unexpected network requests: {:?}",
        requests.lock().unwrap()
    );

    // With `cache_by: etag`, only a HEAD is sent and a fingerprint is returned.
    let etag_yaml = proj.write(
        "etag.yaml",
        &format!(
            "version: 1\nname: remote\nblocks:\n\
             \x20 csv_etag: {{ use: std/ingest.csv, with: {{ path: \"http://{addr}/a.csv\", cache_by: etag }} }}\n"
        ),
    );
    let out = probe(proj.path(), etag_yaml.to_str().unwrap(), tmp.path());
    assert!(out.status.success(), "{}", stderr(&out));
    let v: Value = serde_json::from_str(stdout(&out).trim()).unwrap();
    assert_eq!(v["sources"]["csv_etag"]["error"], Value::Null);
    assert_eq!(
        v["sources"]["csv_etag"]["fingerprint"]
            .as_str()
            .unwrap()
            .len(),
        64
    );
    let reqs = requests.lock().unwrap();
    assert_eq!(reqs.len(), 1, "{reqs:?}");
    assert!(reqs[0].starts_with("HEAD "), "{reqs:?}");
}

#[test]
fn probe_of_an_invalid_file_fails() {
    let proj = WorkDir::new();
    let tmp = WorkDir::new();
    let yaml = proj.write("mallops.yaml", "version: 1\nblocks: [\n");
    let out = probe(proj.path(), yaml.to_str().unwrap(), tmp.path());
    assert!(!out.status.success());
    assert!(stdout(&out).is_empty());
    let missing = probe(proj.path(), "nope.yaml", tmp.path());
    assert!(!missing.status.success());
}
