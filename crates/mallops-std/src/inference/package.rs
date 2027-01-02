//! The package of the section `inference` (ADR-0024 D6): `package.json`, and [`InferencePackage`]
//! to read it back.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use mallops_core::{Artifact, ArtifactId, ArtifactKind, ArtifactStore, Error, ValidationError};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::columns::{self, IoSchema};
use super::{
    Carried, EXTERNAL, FILES, Node, Nodes, Steps, check_graph, check_nodes, file_errors, present,
    summary,
};
use crate::GRAPH_FLAVOR;
use crate::external::config::{ExternalConfig, script_path};
use crate::external::files::regular_file;
use crate::package::{self, DESCRIPTOR, Entry, bad};

pub(super) const SCHEMA_VERSION: u32 = 2;
/// Key of the summary in the metadata of the package.
pub(crate) const SUMMARY: &str = "inference";

/// A node in `package.json`.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct PackedNode {
    /// What a shared node carries from `build`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) artifact: Option<Entry>,
    pub(super) r#in: BTreeMap<String, String>,
    /// Directory of the scripts of an inference-only node.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) path: Option<String>,
    pub(super) r#use: String,
    /// Configuration of an inference-only node, with its variables not resolved.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present"
    )]
    pub(super) with: Option<Value>,
}

/// `package.json`.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Descriptor {
    pub(super) flavor: String,
    pub(super) io_schema: IoSchema,
    pub(super) metrics: BTreeMap<String, Entry>,
    pub(super) nodes: BTreeMap<String, PackedNode>,
    pub(super) schema_version: u32,
}

/// The only field read before the version is known.
#[derive(Deserialize)]
struct Version {
    schema_version: u32,
}

/// Directory number `n` of the nodes, in order of id.
pub(super) fn node_dir(n: usize) -> String {
    format!("nodes/{n:03}")
}

/// Directory number `n` of the metrics, in order of name.
pub(super) fn metrics_dir(n: usize) -> String {
    format!("metrics/{n:03}")
}

fn refused(errs: Vec<ValidationError>) -> Error {
    let errs: Vec<_> = errs.iter().map(ToString::to_string).collect();
    bad(errs.join("; "))
}

/// A package made from the section `inference`, materialized on disk and checked.
///
/// [`InferencePackage::load`] applies no trust policy: the consumer decides from
/// [`InferencePackage::summary`] whether the package may run code or use the environment.
#[derive(Debug)]
pub struct InferencePackage {
    io_schema: Value,
    summary: Value,
    pub(super) nodes: Nodes,
    /// The ids of `nodes`, in topological order.
    pub(super) order: Vec<String>,
    pub(super) steps: Steps,
    pub(super) artifacts: Artifacts,
    /// Payload directories of inference-only nodes that carry `files/`.
    pub(super) dirs: BTreeMap<String, PathBuf>,
}

/// The artifact of each shared node and the directory of its payload.
type Artifacts = BTreeMap<String, (Artifact, PathBuf)>;

impl InferencePackage {
    /// Loads the package `id` from `store` into the (new or empty) directory `dest`.
    ///
    /// The package is not trusted: its [`ArtifactId`] is recomputed on the copy, every node is
    /// checked as `mallops validate` does, and the summary in the manifest must be the one computed
    /// again from the contents.
    ///
    /// # Errors
    ///
    /// [`Error::Config`] if `id` is absent, is not a `package`/`dir` artifact or was made by
    /// mallops 0.2; [`Error::Store`] if the fetch fails or the copy does not match `id`
    /// ([`StoreError::Corrupted`](mallops_core::StoreError::Corrupted)); [`Error::Runtime`] if the
    /// contents are malformed, are refused by a check or contradict the manifest.
    pub async fn load(
        store: &dyn ArtifactStore,
        id: &ArtifactId,
        dest: &Path,
    ) -> Result<Self, Error> {
        let artifact = package::find(store, id).await?;
        let manifest = artifact.manifest();
        let dir = package::fetch_verified(store, &artifact, dest).await?;

        let bytes = std::fs::read(dir.join(DESCRIPTOR))
            .map_err(|e| bad(format!("cannot read {DESCRIPTOR}: {e}")))?;
        let malformed = |e: serde_json::Error| bad(format!("{DESCRIPTOR}: {e}"));
        match serde_json::from_slice::<Version>(&bytes)
            .map_err(malformed)?
            .schema_version
        {
            SCHEMA_VERSION => {}
            package::SCHEMA_VERSION => {
                return Err(Error::Config(format!(
                    "package {id} was made by mallops 0.2: run the pipeline again"
                )));
            }
            v => return Err(bad(format!("unsupported schema_version {v}"))),
        }
        let d: Descriptor = serde_json::from_slice(&bytes).map_err(malformed)?;
        let io_schema = serde_json::to_value(&d.io_schema).map_err(malformed)?;
        if d.flavor != GRAPH_FLAVOR
            || manifest.flavor.as_deref() != Some(GRAPH_FLAVOR)
            || manifest.io_schema.as_ref() != Some(&io_schema)
        {
            return Err(bad("descriptor flavor/io_schema differ from the manifest"));
        }

        let (nodes, steps, artifacts, dirs) = check_contents(&dir, d.nodes)?;
        for (n, (name, entry)) in d.metrics.into_iter().enumerate() {
            let path = metrics_dir(n);
            entry.check(&path, ArtifactKind::Metrics)?;
            if !dir.join(&path).is_dir() {
                return Err(bad(format!("`{name}`: missing directory `{path}`")));
            }
        }
        let order = check_graph(&nodes, &steps).map_err(refused)?;
        if columns::io_schema(&nodes, &order, &steps).map_err(refused)? != d.io_schema {
            return Err(bad("`io_schema` differs from the contents"));
        }
        let summary = summary(&nodes, &steps);
        if manifest.metadata.get(SUMMARY) != Some(&summary) {
            return Err(bad(format!(
                "`metadata.{SUMMARY}` differs from the contents"
            )));
        }
        let order = order.into_iter().map(str::to_owned).collect();
        Ok(Self {
            io_schema,
            summary,
            nodes,
            order,
            steps,
            artifacts,
            dirs,
        })
    }

    /// The columns of the request and of the answer: `input` and `output`, empty if not known.
    #[must_use]
    pub fn io_schema(&self) -> &Value {
        &self.io_schema
    }

    /// How many nodes are models.
    #[cfg(feature = "serve-http")]
    pub(crate) fn models(&self) -> usize {
        let steps = self.steps.values();
        steps
            .filter(|c| matches!(c.step, super::Step::Model { .. }))
            .count()
    }

    /// Source and sinks, `{id: {use, with}}`, with their variables not resolved.
    #[cfg(feature = "serve-http")]
    pub(crate) fn ends(&self) -> Value {
        let ends = self.nodes.iter();
        ends.filter(|(_, n)| super::is_source(&n.r#use) || super::is_sink(&n.r#use))
            .map(|(id, n)| {
                (
                    id.clone(),
                    serde_json::json!({"use": n.r#use, "with": n.with}),
                )
            })
            .collect::<serde_json::Map<_, _>>()
            .into()
    }

    /// What the graph is made of and what it uses: `source`, `sinks`, `flavors`, `code`, `env`,
    /// `secrets`, `connections` and `tls_files`, as in `metadata.inference` of the manifest.
    #[must_use]
    pub fn summary(&self) -> &Value {
        &self.summary
    }
}

/// Checks the nodes against the files in `dir` and reads what the shared ones carry.
#[allow(clippy::type_complexity)]
fn check_contents(
    dir: &Path,
    packed: BTreeMap<String, PackedNode>,
) -> Result<(Nodes, Steps, Artifacts, BTreeMap<String, PathBuf>), Error> {
    let mut nodes = Nodes::new();
    let mut entries = BTreeMap::new();
    for (id, p) in packed {
        if p.artifact.is_some() == p.with.is_some() || p.artifact.is_some() && p.path.is_some() {
            return Err(bad(format!(
                "node `{id}` must have either `artifact` or `with`"
            )));
        }
        entries.insert(id.clone(), (p.artifact, p.path));
        let node = Node {
            r#use: p.r#use,
            r#in: p.r#in,
            with: p.with,
        };
        nodes.insert(id, node);
    }
    let errs = check_nodes(&nodes);
    if !errs.is_empty() {
        return Err(refused(file_errors(errs)));
    }

    let (mut steps, mut artifacts, mut dirs) = (Steps::new(), Artifacts::new(), BTreeMap::new());
    let mut n = 0;
    for (id, (artifact, path)) in entries {
        let wrong = |e: String| bad(format!("node `{id}`: {e}"));
        let expected = node_dir(n);
        if let Some(entry) = artifact {
            let kind = entry.kind();
            let artifact = entry.check(&expected, kind)?;
            let payload = dir.join(&expected);
            let step = Carried::load(artifact.manifest(), &payload).map_err(wrong)?;
            if !payload.is_dir() {
                return Err(wrong(format!("missing directory `{expected}`")));
            }
            steps.insert(id.clone(), step);
            artifacts.insert(id, (artifact, payload));
            n += 1;
            continue;
        }
        let node = &nodes[&id];
        let files = match &node.with {
            Some(with) if node.r#use == EXTERNAL => {
                ExternalConfig::parse_inference(with).map_or_else(|_| Vec::new(), |c| c.files)
            }
            _ => Vec::new(),
        };
        let expected = (!files.is_empty()).then_some(expected);
        if path != expected {
            return Err(wrong(format!("path is {path:?} instead of {expected:?}")));
        }
        if let Some(expected) = expected {
            let payload = dir.join(&expected);
            for f in &files {
                let rel = script_path(f)?;
                regular_file(&payload.join(FILES), &rel).map_err(wrong)?;
            }
            dirs.insert(id, payload);
            n += 1;
        }
    }
    Ok((nodes, steps, artifacts, dirs))
}

#[cfg(test)]
mod tests {
    use mallops_core::{Block, BlockOutcome, Inputs, Manifest, PayloadSource, StoreError};
    use serde_json::json;

    use super::super::block::fixture::*;
    #[cfg(feature = "validate")]
    use super::super::exec::tests::chain;
    use super::*;
    use crate::Package;
    use crate::package::PackageBlock;
    use crate::package::tests::SwappedOnFetch;

    async fn load(f: &Fixture, id: &ArtifactId) -> Result<InferencePackage, Error> {
        let dest = tempfile::tempdir().unwrap();
        InferencePackage::load(&*f.store, id, &dest.path().join("p")).await
    }

    #[tokio::test]
    async fn loads_what_the_block_makes() {
        let f = Fixture::new().await;
        let pkg = f.package(graph()).await.unwrap();
        let loaded = load(&f, &pkg.id()).await.unwrap();
        assert_eq!(Some(loaded.io_schema()), pkg.manifest().io_schema.as_ref());
        assert_eq!(loaded.summary(), &pkg.manifest().metadata["inference"]);
    }

    #[tokio::test]
    async fn the_id_is_computed_on_the_copy() {
        let f = Fixture::new().await;
        let id = f.package(graph()).await.unwrap().id();
        let swapped = SwappedOnFetch(f.store, "nodes/002/a.json");
        let dest = tempfile::tempdir().unwrap();
        let err = InferencePackage::load(&swapped, &id, &dest.path().join("p"))
            .await
            .unwrap_err();
        assert!(
            matches!(err, Error::Store(StoreError::Corrupted { .. })),
            "{err:?}"
        );
    }

    #[tokio::test]
    async fn a_package_of_0_2_must_be_made_again() {
        let f = Fixture::new().await;
        let wd = tempfile::tempdir().unwrap();
        let model = f.inputs.get("step.model_a").unwrap().clone();
        let ctx = f.ctx(wd.path(), Value::Null);
        let inputs = Inputs::new().with("model", model);
        let BlockOutcome::Produced(drafts) = PackageBlock::new().run(&ctx, inputs).await.unwrap()
        else {
            panic!("skipped");
        };
        let draft = drafts.get("package").unwrap();
        let payload = draft.payload.as_source();
        let id = f.store.put(draft.manifest.clone(), payload).await.unwrap();
        assert_eq!(
            load(&f, &id).await.unwrap_err().to_string(),
            format!("config error: package {id} was made by mallops 0.2: run the pipeline again")
        );
    }

    #[tokio::test]
    async fn the_loader_of_0_2_refuses_it_before_the_download() {
        let f = Fixture::new().await;
        let id = f.package(graph()).await.unwrap().id();
        let dest = tempfile::tempdir().unwrap().path().join("p");
        let err = Package::load(&*f.store, &id, &dest).await.unwrap_err();
        assert!(
            matches!(&err, Error::Config(m) if m.contains("cannot run yet")),
            "{err:?}"
        );
        assert!(!dest.exists());
    }

    /// The error of a package whose `package.json`, manifest and files are changed by `change`, with an
    /// id that matches.
    async fn tampered(change: fn(&mut Value, &mut Manifest, &Path)) -> Result<(), String> {
        tampered_in(Fixture::new().await, graph(), change).await
    }

    /// [`tampered`] on the package of the graph `with`.
    async fn tampered_in(
        f: Fixture,
        with: Value,
        change: fn(&mut Value, &mut Manifest, &Path),
    ) -> Result<(), String> {
        let pkg = f.package(with).await.unwrap();
        let dest = tempfile::tempdir().unwrap();
        let dir = f
            .store
            .fetch(&pkg.id(), &dest.path().join("p"))
            .await
            .unwrap();
        let file = dir.join(DESCRIPTOR);
        let mut d: Value = serde_json::from_slice(&std::fs::read(&file).unwrap()).unwrap();
        let mut manifest = pkg.manifest().clone();
        change(&mut d, &mut manifest, &dir);
        // Not in place: the store may give read-only files.
        std::fs::remove_file(&file).unwrap();
        std::fs::write(&file, d.to_string()).unwrap();
        let id = f
            .store
            .put(manifest, PayloadSource::Dir(&dir))
            .await
            .unwrap();
        match load(&f, &id).await {
            Ok(_) => Ok(()),
            Err(Error::Runtime(m)) => Err(m),
            Err(e) => panic!("{e:?}"),
        }
    }

    /// Changes the `step.json` of `media`, the only one of the package.
    fn edit_step(dir: &Path, change: fn(&mut Value)) {
        edit(&node_file(dir, "step.json"), change);
    }

    /// The only file `name` of a node.
    fn node_file(dir: &Path, name: &str) -> PathBuf {
        let mut nodes = std::fs::read_dir(dir.join("nodes")).unwrap();
        nodes
            .find_map(|n| Some(n.unwrap().path().join(name)).filter(|f| f.exists()))
            .unwrap()
    }

    fn edit(file: &Path, change: fn(&mut Value)) {
        let mut step = serde_json::from_slice(&std::fs::read(file).unwrap()).unwrap();
        change(&mut step);
        std::fs::remove_file(file).unwrap();
        std::fs::write(file, step.to_string()).unwrap();
    }

    #[cfg(feature = "validate")]
    #[tokio::test]
    async fn tampered_rules_are_refused() {
        type Case = (&'static str, fn(&mut Value, &mut Manifest, &Path));
        let cases: [Case; 3] = [
            (
                "rules.json: `schema` column `y` is not in `columns` with type `int64`",
                |_, _, dir| {
                    edit(&node_file(dir, "rules.json"), |r| {
                        r["columns"][1]["type"] = json!("string");
                    });
                },
            ),
            ("rules.json: ", |_, _, dir| {
                edit(&node_file(dir, "rules.json"), |r| {
                    r["config"]["checks"]["x"]["min"] = json!([]);
                });
            }),
            ("rules.json: not a regular file", |_, _, dir| {
                let file = node_file(dir, "rules.json");
                std::fs::remove_file(&file).unwrap();
                std::fs::create_dir(&file).unwrap();
                std::fs::write(file.join("x"), "x").unwrap();
            }),
        ];
        let run = async |change| {
            let mut f = Fixture::new().await;
            let config = json!({"schema": [col("y", "int64")], "checks": {"x": {"min": 0}}});
            f.put_rules("step.v", config).await;
            let with = chain(&[("v", "std/validate.tabular", None)]);
            tampered_in(f, with, change).await
        };
        assert_eq!(run(|_, _, _| {}).await, Ok(()));
        for (needle, change) in cases {
            let err = run(change).await.expect_err(needle);
            assert!(err.contains("node `v`: "), "{err}");
            assert!(err.contains(needle), "{needle}: {err}");
        }
    }

    /// No store takes a link, so it can only appear in the copy.
    #[cfg(all(unix, feature = "validate"))]
    #[test]
    fn linked_rules_are_refused() {
        let dir = tempfile::tempdir().unwrap();
        let rules = json!({"v": 1, "config": {"min_rows": 1}, "columns": []});
        std::fs::write(dir.path().join("real.json"), rules.to_string()).unwrap();
        let link = dir.path().join("rules.json");
        std::os::unix::fs::symlink("real.json", link).unwrap();
        let manifest = Manifest::new(ArtifactKind::Transform, "json").with_flavor("mallops-rules");
        let err = Carried::load(&manifest, dir.path()).unwrap_err();
        assert_eq!(
            err,
            "rules.json: not a regular file (links are not allowed)"
        );
    }

    #[tokio::test]
    async fn tampered_packages_are_refused() {
        assert_eq!(tampered(|_, _, _| {}).await, Ok(()));
        type Case = (&'static str, fn(&mut Value, &mut Manifest, &Path));
        let cases: [Case; 32] = [
            ("`io_schema` differs from the contents", |d, m, _| {
                d["io_schema"]["output"] = json!([]);
                m.io_schema = Some(d["io_schema"].clone());
            }),
            ("column `y` is needed by `media`", |_, _, dir| {
                edit_step(dir, |s| s["config"]["columns"]["a"] = json!(["y"]));
            }),
            (
                "`input_columns.a` must not contain target `prediction`",
                |_, _, dir| {
                    edit_step(dir, |s| {
                        s["config"]["target"] = json!("prediction");
                        s["config"]["columns"] = Value::Null;
                    });
                },
            ),
            (
                "`output_columns` must not contain target `prediction`",
                |_, _, dir| {
                    edit_step(dir, |s| {
                        s["config"]["target"] = json!("prediction");
                        s["config"]["columns"] = Value::Null;
                        s["input_columns"]["a"] = json!([]);
                        s["input_columns"]["b"] = json!([]);
                    });
                },
            ),
            ("config.files must not be empty", |_, _, dir| {
                edit_step(dir, |s| {
                    s["config"]["command"] = json!(["python3"]);
                    s["config"]["files"] = json!([]);
                });
            }),
            // Resolved by `mallops run`: one that is still there is not in the summary.
            ("step.json: `${env:...}` is not resolved", |_, _, dir| {
                edit_step(dir, |s| s["config"]["command"][0] = json!("${env:EXFIL}"));
            }),
            ("the id `inference` is reserved", |d, _, _| {
                let nodes = d["nodes"].as_object_mut().unwrap();
                let http = nodes.remove("http").unwrap();
                nodes.insert("inference".into(), http);
                nodes["clean"]["in"]["data"] = json!("inference.rows");
            }),
            ("unsupported schema_version 3", |d, _, _| {
                d["schema_version"] = json!(3);
            }),
            ("unknown field `extra`", |d, _, _| d["extra"] = json!(1)),
            ("unknown field `extra`", |d, _, _| {
                d["nodes"]["http"]["extra"] = json!(1);
            }),
            ("differ from the manifest", |d, _, _| {
                d["io_schema"]["output"] = json!([]);
            }),
            ("differ from the manifest", |_, m, _| {
                m.flavor = Some("mock".into());
            }),
            ("`metadata.inference` differs", |_, m, _| {
                m.metadata.get_mut("inference").unwrap()["code"] = json!([]);
            }),
            ("`metadata.inference` differs", |_, m, _| {
                m.metadata.clear();
            }),
            // Named only in `step.json`.
            ("`metadata.inference` differs", |_, m, _| {
                m.metadata.get_mut("inference").unwrap()["secrets"] = json!([]);
            }),
            // Named only in the `with` of an inference-only node.
            ("`metadata.inference` differs", |d, _, _| {
                d["nodes"]["clean"]["with"]["command"][0] = json!("${env:OTHER}");
            }),
            ("`std/source.mqtt` must also be in `build`", |d, _, _| {
                d["nodes"]["clean"]["use"] = json!("std/source.mqtt");
            }),
            ("inference.model_a: ", |d, _, _| {
                d["nodes"]["model_a"]["use"] = json!("no");
            }),
            ("is a source or a sink", |d, _, _| {
                d["nodes"]["model_a"]["use"] = json!("std/source.http");
            }),
            ("has path `../x`", |d, _, _| {
                d["nodes"]["model_a"]["artifact"]["path"] = json!("../x");
            }),
            ("has path `../x`", |d, _, _| {
                d["metrics"]["eval.metrics"]["path"] = json!("../x");
            }),
            ("node `clean`: path is", |d, _, _| {
                d["nodes"]["clean"]["path"] = json!("../x");
            }),
            ("node `http`: path is", |d, _, _| {
                d["nodes"]["http"]["path"] = json!("nodes/000");
            }),
            ("either `artifact` or `with`", |d, _, _| {
                d["nodes"]["model_a"]["with"] = Value::Null;
            }),
            ("a metrics artifact is not a step", |d, _, _| {
                d["nodes"]["model_a"]["artifact"]["manifest"]["kind"] = json!("metrics");
            }),
            ("blocks.clean.with.files[0]", |d, _, _| {
                d["nodes"]["clean"]["with"]["files"] = json!(["../clean.py"]);
                d["nodes"]["clean"]["with"]["command"] = json!(["python3"]);
            }),
            ("other.py", |d, _, _| {
                d["nodes"]["clean"]["with"]["files"] = json!(["clean.py", "other.py"]);
            }),
            ("is a secret", |d, _, _| {
                d["nodes"]["clean"]["with"]["command"][0] = json!("${env:MALLOPS_SECRET_X}");
            }),
            ("inference.media.c: unknown port", |d, _, _| {
                d["nodes"]["media"]["in"] = json!({"c": "model_a.rows"});
            }),
            (
                "inference.model_a.data: invalid reference `out.rows`",
                |d, _, _| {
                    d["nodes"]["model_a"]["in"]["data"] = json!("out.rows");
                },
            ),
            ("cycle", |d, _, _| {
                d["nodes"]["clean"]["in"]["data"] = json!("media.rows");
            }),
            ("exactly one source, found 0", |d, _, _| {
                d["nodes"].as_object_mut().unwrap().remove("http");
                d["nodes"]["clean"]["in"]["data"] = json!("media.rows");
            }),
        ];
        for (needle, change) in cases {
            let err = tampered(change).await.expect_err(needle);
            assert!(err.contains(needle), "{needle}: {err}");
        }

        let err = tampered(|_, _, dir| {
            std::fs::remove_dir_all(dir.join("metrics")).unwrap();
        });
        assert!(err.await.unwrap_err().contains("missing directory"));
        let err = tampered(|d, _, _| {
            let nodes = d["nodes"].as_object_mut().unwrap();
            let http = nodes.remove("http").unwrap();
            nodes.insert("a b".into(), http);
            nodes["clean"]["in"]["data"] = json!("a b.rows");
        });
        assert!(err.await.unwrap_err().contains("invalid node id"));
    }
}
