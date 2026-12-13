//! Model registry: named models with numbered versions of `package` artifacts and stages.
//!
//! Stored in the store's metadata namespace, never in artifacts:
//!
//! - `registry/<model>/<n>.json` = `{"v":1,"package","run","registered_at"}`, written once per
//!   version (`n` = highest numeric stem + 1);
//! - `registry/<model>/stages/<ulid>.json` = `{"v":1,"version","stage"}`, append-only stage
//!   transitions. The current state is their replay in ULID order; the ULID also carries the
//!   transition time.
//!
//! A single writer per model is assumed for [`register`]: concurrent registers can still overwrite
//! each other in a small window (a compare-and-swap on metadata is tracked by #120).

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::str::FromStr;
use std::time::SystemTime;

use serde::{Deserialize, Serialize};
use ulid::Ulid;

use crate::{
    ArtifactId, ArtifactKind, ArtifactStore, Error, RelPath, RunId, StoreError, Timestamp,
};

const ROOT: &str = "registry";
const STAGES: &str = "stages";
const DOC_VERSION: u32 = 1;

/// Lifecycle stage of a model version. A version has no stage until it is promoted.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
#[non_exhaustive]
pub enum Stage {
    /// Candidate under validation; several versions may be in staging.
    Staging,
    /// Served version; at most one per model (promoting another archives the previous one).
    Production,
    /// Retired version.
    Archived,
}

impl Stage {
    /// Lowercase name (`staging`, `production`, `archived`).
    #[must_use]
    pub const fn as_str(&self) -> &'static str {
        match self {
            Self::Staging => "staging",
            Self::Production => "production",
            Self::Archived => "archived",
        }
    }
}

impl fmt::Display for Stage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for Stage {
    type Err = Error;

    fn from_str(s: &str) -> Result<Self, Error> {
        match s {
            "staging" => Ok(Self::Staging),
            "production" => Ok(Self::Production),
            "archived" => Ok(Self::Archived),
            _ => Err(Error::Config(format!(
                "invalid stage `{s}` (expected staging, production or archived)"
            ))),
        }
    }
}

/// One registered version of a model.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Version {
    /// Version number, starting at 1.
    pub number: u64,
    /// The registered `package` artifact.
    pub package: ArtifactId,
    /// Run that produced (or, on a cache hit, last reused) the package, when known.
    pub run: Option<RunId>,
    /// Registration time (RFC 3339, UTC).
    pub registered_at: String,
    /// Current stage after replaying the transitions; `None` if never promoted.
    pub stage: Option<Stage>,
}

/// One stage transition, as recorded by [`promote`].
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Transition {
    /// Version moved.
    pub version: u64,
    /// Stage it was moved to.
    pub stage: Stage,
    /// When (RFC 3339, UTC, millisecond precision).
    pub at: String,
}

/// A model's registry state: versions in numeric order and the transition history, oldest first.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Model {
    /// Model name.
    pub name: String,
    /// Versions, ascending by number.
    pub versions: Vec<Version>,
    /// Stage transitions, oldest first.
    pub history: Vec<Transition>,
}

impl Model {
    /// The version in production, if any.
    #[must_use]
    pub fn production(&self) -> Option<&Version> {
        self.versions
            .iter()
            .find(|v| v.stage == Some(Stage::Production))
    }

    /// Resolves `selector`: a number selects that version, otherwise a stage selects the version
    /// most recently moved to it that is still there. `Ok(None)` when nothing matches.
    ///
    /// # Errors
    ///
    /// [`Error::Config`] if `selector` is neither a number nor a stage.
    pub fn resolve(&self, selector: &str) -> Result<Option<&Version>, Error> {
        if let Ok(n) = selector.parse::<u64>() {
            return Ok(self.versions.iter().find(|v| v.number == n));
        }
        let stage: Stage = selector.parse()?;
        Ok(self
            .history
            .iter()
            .rev()
            .filter(|t| t.stage == stage)
            .find_map(|t| {
                self.versions
                    .iter()
                    .find(|v| v.number == t.version && v.stage == Some(stage))
            }))
    }
}

#[derive(Serialize, Deserialize)]
struct VersionDoc {
    v: u32,
    package: ArtifactId,
    run: Option<String>,
    registered_at: String,
}

#[derive(Serialize, Deserialize)]
struct StageDoc {
    v: u32,
    version: u64,
    stage: Stage,
}

/// `registry/<name>`, after checking `name` against `[a-z0-9]([a-z0-9._-]{0,62}[a-z0-9])?`.
fn model_dir(name: &str) -> Result<RelPath, Error> {
    let b = name.as_bytes();
    let alnum = |c: &u8| c.is_ascii_lowercase() || c.is_ascii_digit();
    let ok = (1..=64).contains(&b.len())
        && b.first().is_some_and(alnum)
        && b.last().is_some_and(alnum)
        && b.iter().all(|c| alnum(c) || b"._-".contains(c));
    let invalid = || {
        Error::Config(format!(
            "invalid model name `{name}` (lowercase letters, digits, `.`, `_`, `-`; \
             starting and ending with a letter or digit; at most 64 characters)"
        ))
    };
    if !ok {
        return Err(invalid());
    }
    RelPath::parse(&format!("{ROOT}/{name}")).map_err(|_| invalid())
}

fn child(dir: &RelPath, rest: &str) -> Result<RelPath, Error> {
    RelPath::parse(&format!("{}/{rest}", dir.as_str()))
}

fn malformed(key: &RelPath, err: impl fmt::Display) -> Error {
    Error::Store(StoreError::Backend(format!(
        "malformed registry entry `{}`: {err}",
        key.as_str()
    )))
}

/// Version number of `key` if it is `<dir>/<n>.json`.
fn version_of(dir: &RelPath, key: &RelPath) -> Option<u64> {
    let rest = key.as_str().strip_prefix(dir.as_str())?.strip_prefix('/')?;
    rest.strip_suffix(".json")?.parse().ok()
}

/// Transition ULID of `key` if it is `<dir>/stages/<ulid>.json`.
fn transition_of(dir: &RelPath, key: &RelPath) -> Option<Ulid> {
    let rest = key.as_str().strip_prefix(dir.as_str())?.strip_prefix('/')?;
    let stem = rest
        .strip_prefix(STAGES)?
        .strip_prefix('/')?
        .strip_suffix(".json")?;
    Ulid::from_string(stem).ok()
}

fn rfc3339(time: SystemTime) -> Result<String, Error> {
    serde_json::to_value(Timestamp::new(time))
        .ok()
        .and_then(|v| v.as_str().map(str::to_owned))
        .ok_or_else(|| Error::Runtime("cannot format timestamp".to_owned()))
}

/// Registers `package` as the next version of model `name` and returns its number.
///
/// `run` is the run that produced the package, when known.
///
/// # Errors
///
/// [`Error::Config`] if `name` is invalid, `package` is missing from the store or is not a
/// `package` artifact, or the version number was taken concurrently (retry); store errors.
pub async fn register(
    store: &dyn ArtifactStore,
    name: &str,
    package: &ArtifactId,
    run: Option<RunId>,
) -> Result<u64, Error> {
    let dir = model_dir(name)?;
    match store.get(package).await? {
        Some(a) if a.manifest().kind == ArtifactKind::Package => {}
        Some(a) => {
            return Err(Error::Config(format!(
                "artifact {package} is a {}, not a package",
                a.manifest().kind
            )));
        }
        None => {
            return Err(Error::Config(format!(
                "package {package} not found in the store"
            )));
        }
    }
    let keys = store.list_meta(&dir).await?;
    let next = keys
        .iter()
        .filter_map(|k| version_of(&dir, k))
        .max()
        .map_or(Some(1), |n| n.checked_add(1))
        .ok_or_else(|| Error::Config(format!("model `{name}` has too many versions")))?;
    let key = child(&dir, &format!("{next}.json"))?;
    // ponytail: check-then-put narrows, but does not close, the race between two registers;
    // a metadata compare-and-swap (#120) closes it.
    if store.get_meta(&key).await?.is_some() {
        return Err(Error::Config(format!(
            "concurrent register of model `{name}` version {next}, retry"
        )));
    }
    let doc = VersionDoc {
        v: DOC_VERSION,
        package: *package,
        run: run.map(|r| r.to_string()),
        registered_at: rfc3339(SystemTime::now())?,
    };
    let bytes = serde_json::to_vec(&doc)
        .map_err(|e| Error::Runtime(format!("cannot serialize registry entry: {e}")))?;
    store.put_meta(&key, &bytes).await?;
    Ok(next)
}

/// Moves `version` of model `name` to `stage`. Promoting a version to production archives the
/// previous production version; rolling back is promoting an older version.
///
/// # Errors
///
/// [`Error::Config`] if `name` is invalid or the model or version does not exist; store errors.
pub async fn promote(
    store: &dyn ArtifactStore,
    name: &str,
    version: u64,
    stage: Stage,
) -> Result<(), Error> {
    let dir = model_dir(name)?;
    let keys = store.list_meta(&dir).await?;
    let mut versions = keys.iter().filter_map(|k| version_of(&dir, k)).peekable();
    if versions.peek().is_none() {
        return Err(Error::Config(format!("model `{name}` not found")));
    }
    if !versions.any(|n| n == version) {
        return Err(Error::Config(format!(
            "model `{name}` has no version {version}"
        )));
    }
    // Monotonic even within one millisecond or behind a skewed clock: never below the last key.
    let last = keys.iter().filter_map(|k| transition_of(&dir, k)).max();
    let id = match last.and_then(|u| u.increment()) {
        Some(next) => Ulid::new().max(next),
        None => Ulid::new(),
    };
    let key = child(&dir, &format!("{STAGES}/{id}.json"))?;
    let doc = StageDoc {
        v: DOC_VERSION,
        version,
        stage,
    };
    let bytes = serde_json::to_vec(&doc)
        .map_err(|e| Error::Runtime(format!("cannot serialize registry entry: {e}")))?;
    store.put_meta(&key, &bytes).await
}

/// Loads model `name`, or `Ok(None)` if it has no versions.
///
/// # Errors
///
/// [`Error::Config`] if `name` is invalid; [`StoreError::Backend`] for malformed entries; store
/// errors.
pub async fn load(store: &dyn ArtifactStore, name: &str) -> Result<Option<Model>, Error> {
    let dir = model_dir(name)?;
    let mut versions = BTreeMap::new();
    let mut transitions = BTreeMap::new();
    for key in store.list_meta(&dir).await? {
        let (number, ulid) = (version_of(&dir, &key), transition_of(&dir, &key));
        if number.is_none() && ulid.is_none() {
            continue;
        }
        let Some(bytes) = store.get_meta(&key).await? else {
            continue; // deleted since listed
        };
        if let Some(n) = number {
            let doc: VersionDoc = serde_json::from_slice(&bytes).map_err(|e| malformed(&key, e))?;
            if doc.v != DOC_VERSION {
                return Err(malformed(&key, format!("unsupported v {}", doc.v)));
            }
            let run = doc
                .run
                .map(|r| r.parse::<RunId>())
                .transpose()
                .map_err(|e| malformed(&key, e))?;
            versions.insert(
                n,
                Version {
                    number: n,
                    package: doc.package,
                    run,
                    registered_at: doc.registered_at,
                    stage: None,
                },
            );
        } else if let Some(u) = ulid {
            let doc: StageDoc = serde_json::from_slice(&bytes).map_err(|e| malformed(&key, e))?;
            if doc.v != DOC_VERSION {
                return Err(malformed(&key, format!("unsupported v {}", doc.v)));
            }
            transitions.insert(u, doc);
        }
    }
    if versions.is_empty() {
        return Ok(None);
    }
    let mut history = Vec::with_capacity(transitions.len());
    for (u, t) in transitions {
        if t.stage == Stage::Production {
            for v in versions.values_mut() {
                if v.stage == Some(Stage::Production) {
                    v.stage = Some(Stage::Archived);
                }
            }
        }
        if let Some(v) = versions.get_mut(&t.version) {
            v.stage = Some(t.stage);
        }
        history.push(Transition {
            version: t.version,
            stage: t.stage,
            at: rfc3339(u.datetime())?,
        });
    }
    Ok(Some(Model {
        name: name.to_owned(),
        versions: versions.into_values().collect(),
        history,
    }))
}

/// Names of all registered models, sorted.
///
/// # Errors
///
/// Store errors.
pub async fn list(store: &dyn ArtifactStore) -> Result<Vec<String>, Error> {
    let root = RelPath::parse(ROOT)?;
    let names: BTreeSet<String> = store
        .list_meta(&root)
        .await?
        .iter()
        .filter_map(|k| k.as_str().split('/').nth(1).map(str::to_owned))
        .collect();
    Ok(names.into_iter().collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{LocalStore, Manifest, MemoryStore, PayloadSource};

    async fn package(store: &dyn ArtifactStore, tag: &[u8]) -> ArtifactId {
        store
            .put(
                Manifest::new(ArtifactKind::Package, "dir"),
                PayloadSource::Bytes(tag),
            )
            .await
            .unwrap()
    }

    fn stage_of(m: &Model, n: u64) -> Option<Stage> {
        m.versions.iter().find(|v| v.number == n).unwrap().stage
    }

    #[tokio::test]
    async fn register_promote_and_rollback() {
        let store = MemoryStore::new();
        let (p1, p2) = (package(&store, b"1").await, package(&store, b"2").await);
        let run = RunId::new();
        assert_eq!(register(&store, "churn", &p1, Some(run)).await.unwrap(), 1);
        assert_eq!(register(&store, "churn", &p2, None).await.unwrap(), 2);

        let m = load(&store, "churn").await.unwrap().unwrap();
        assert_eq!(m.versions.len(), 2);
        assert_eq!(m.versions[0].run, Some(run));
        assert_eq!(m.versions[1].run, None);
        assert!(m.versions.iter().all(|v| v.stage.is_none()));
        assert!(m.production().is_none());

        promote(&store, "churn", 1, Stage::Production)
            .await
            .unwrap();
        promote(&store, "churn", 2, Stage::Staging).await.unwrap();
        promote(&store, "churn", 2, Stage::Production)
            .await
            .unwrap();
        let m = load(&store, "churn").await.unwrap().unwrap();
        assert_eq!(m.production().unwrap().package, p2);
        assert_eq!(stage_of(&m, 1), Some(Stage::Archived));
        assert_eq!(m.history.len(), 3);

        // Rollback is one promote.
        promote(&store, "churn", 1, Stage::Production)
            .await
            .unwrap();
        let m = load(&store, "churn").await.unwrap().unwrap();
        assert_eq!(m.production().unwrap().number, 1);
        assert_eq!(stage_of(&m, 2), Some(Stage::Archived));
        assert_eq!(m.resolve("production").unwrap().unwrap().number, 1);
        assert_eq!(m.resolve("2").unwrap().unwrap().package, p2);
        assert!(m.resolve("staging").unwrap().is_none());
        assert!(m.resolve("9").unwrap().is_none());
        assert!(m.resolve("latest").is_err());
        assert_eq!(list(&store).await.unwrap(), vec!["churn".to_owned()]);
    }

    #[tokio::test]
    async fn three_promotes_without_sleep_keep_order() {
        let store = MemoryStore::new();
        let p = package(&store, b"p").await;
        for _ in 0..3 {
            register(&store, "m", &p, None).await.unwrap();
        }
        for n in [1, 2, 3] {
            promote(&store, "m", n, Stage::Production).await.unwrap();
        }
        let m = load(&store, "m").await.unwrap().unwrap();
        assert_eq!(m.production().unwrap().number, 3);
        let order: Vec<u64> = m.history.iter().map(|t| t.version).collect();
        assert_eq!(order, [1, 2, 3]);
    }

    #[tokio::test]
    async fn eleven_registers_number_numerically() {
        let store = MemoryStore::new();
        let p = package(&store, b"p").await;
        for want in 1..=11 {
            assert_eq!(register(&store, "m", &p, None).await.unwrap(), want);
        }
        let m = load(&store, "m").await.unwrap().unwrap();
        let numbers: Vec<u64> = m.versions.iter().map(|v| v.number).collect();
        assert_eq!(numbers, (1..=11).collect::<Vec<_>>());
    }

    #[tokio::test]
    async fn register_never_overwrites_existing_version() {
        let store = MemoryStore::new();
        let p = package(&store, b"p").await;
        let other = package(&store, b"other").await;
        let doc = format!(r#"{{"v":1,"package":"{other}","run":null,"registered_at":"x"}}"#);
        let key = RelPath::parse("registry/m/1.json").unwrap();
        store.put_meta(&key, doc.as_bytes()).await.unwrap();
        assert_eq!(register(&store, "m", &p, None).await.unwrap(), 2);
        let m = load(&store, "m").await.unwrap().unwrap();
        assert_eq!(m.versions[0].package, other);
    }

    #[tokio::test]
    async fn invalid_names_and_missing_entries() {
        let store = MemoryStore::new();
        let p = package(&store, b"p").await;
        for bad in ["../x", "A", "a/b", "a@b", "a.", "con", "", &"a".repeat(65)] {
            let err = register(&store, bad, &p, None).await.unwrap_err();
            assert!(
                matches!(&err, Error::Config(m) if m.contains("invalid model name")),
                "{bad}: {err}"
            );
        }
        assert!(load(&store, "nope").await.unwrap().is_none());
        assert!(matches!(
            promote(&store, "nope", 1, Stage::Staging).await,
            Err(Error::Config(_))
        ));
        register(&store, "m", &p, None).await.unwrap();
        assert!(matches!(
            promote(&store, "m", 2, Stage::Staging).await,
            Err(Error::Config(_))
        ));
        let missing = ArtifactId::from_bytes([7; 32]);
        assert!(matches!(
            register(&store, "m", &missing, None).await,
            Err(Error::Config(_))
        ));
        let blob = store
            .put(
                Manifest::new(ArtifactKind::Blob, "bin"),
                PayloadSource::Bytes(b"b"),
            )
            .await
            .unwrap();
        assert!(matches!(
            register(&store, "m", &blob, None).await,
            Err(Error::Config(_))
        ));
        assert!("bogus".parse::<Stage>().is_err());
    }

    #[tokio::test]
    async fn local_store_round_trip() {
        let dir = tempfile::tempdir().unwrap();
        let store = LocalStore::new(dir.path()).unwrap();
        let p = package(&store, b"p").await;
        for _ in 0..10 {
            register(&store, "m.v-1_x", &p, None).await.unwrap();
        }
        promote(&store, "m.v-1_x", 10, Stage::Production)
            .await
            .unwrap();
        let m = load(&store, "m.v-1_x").await.unwrap().unwrap();
        assert_eq!(m.versions.len(), 10);
        assert_eq!(m.production().unwrap().number, 10);
        assert_eq!(list(&store).await.unwrap(), vec!["m.v-1_x".to_owned()]);
    }
}
