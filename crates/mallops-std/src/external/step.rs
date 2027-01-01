//! Packaging of `std/external`'s `step` output (`mallops-rows`), script materialization, and
//! Parquet schema inspection (ADR-0024 D2, D3, D4, D9).

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::path::Path;

use arrow_schema::SchemaRef;
use mallops_core::{ArtifactKind, DraftPayload, Error, Manifest, OutputDraft, RelPath};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use serde::Serialize;
use serde_json::Value;

use super::config::{ExternalConfig, ReadColumns};
use crate::ingest::{Column, ColumnType, DATA_FILE};

/// Flavor of the automatic `step` output of `std/external` with `files` (ADR-0024 D2).
pub(crate) const ROWS_FLAVOR: &str = "mallops-rows";

/// File name of the step descriptor inside the `step` payload.
const STEP_FILE: &str = "step.json";

/// Subdirectory holding the scripts in the workdir and in the `step` payload.
pub(crate) const FILES_DIR: &str = "files";

/// Subdirectory holding what the script learned in `build`.
pub(crate) const STATE_DIR: &str = "state";

/// Directory created inside the workdir for the clean `step` payload (never the `files/` the
/// script executed in).
const STEP_STAGING_DIR: &str = ".mallops-step";

pub(super) fn io_err(path: &Path) -> impl Fn(std::io::Error) -> Error + '_ {
    move |e| Error::Runtime(format!("{}: {e}", path.display()))
}

/// Writes `files` under `dir`, creating parent directories as needed.
///
/// When `executable` is `true`, every file gets mode `0o700` on Unix so scripts without the exec
/// bit in the repository or materialized from a store can run as `./run.sh` (reusable by #289).
pub(crate) fn write_files(
    dir: &Path,
    files: &BTreeMap<RelPath, Vec<u8>>,
    executable: bool,
) -> Result<(), Error> {
    fs::create_dir_all(dir).map_err(io_err(dir))?;
    for (rel, bytes) in files {
        let dest = dir.join(rel.as_path());
        if let Some(parent) = dest.parent() {
            fs::create_dir_all(parent).map_err(io_err(parent))?;
        }
        fs::write(&dest, bytes).map_err(io_err(&dest))?;
        #[cfg(unix)]
        if executable {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&dest, fs::Permissions::from_mode(0o700)).map_err(io_err(&dest))?;
        }
        #[cfg(not(unix))]
        let _ = executable;
    }
    Ok(())
}

/// Opens `path` without following symlinks and returns its Arrow schema if it is a readable
/// Parquet file.
pub(crate) fn parquet_schema(path: &Path) -> Result<SchemaRef, String> {
    let meta = fs::symlink_metadata(path).map_err(|e| e.to_string())?;
    if !meta.is_file() {
        return Err("not a regular file".into());
    }
    let file = File::open(path).map_err(|e| e.to_string())?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file).map_err(|e| e.to_string())?;
    Ok(builder.schema().clone())
}

/// Checks `with.columns` against the real Arrow schemas of Parquet inputs: the map form for every
/// listed Parquet input, or the list form when the block declares a single input.
pub(crate) fn check_columns_against_inputs(
    cfg: &ExternalConfig,
    input_schemas: &BTreeMap<String, SchemaRef>,
) -> Result<(), Error> {
    let Some(columns) = &cfg.columns else {
        return Ok(());
    };
    let check = |port: &str, cols: &[String]| -> Result<(), Error> {
        let Some(schema) = input_schemas.get(port) else {
            return Ok(());
        };
        for col in cols {
            if schema.field_with_name(col).is_err() {
                return Err(Error::Runtime(format!(
                    "with.columns: column `{col}` is not in input `{port}`"
                )));
            }
        }
        Ok(())
    };
    match columns {
        ReadColumns::ByInput(map) => {
            for (port, cols) in map {
                check(port, cols)?;
            }
        }
        ReadColumns::One(cols) if cfg.inputs.len() == 1 => {
            if let Some(port) = cfg.inputs.keys().next() {
                check(port, cols)?;
            }
        }
        ReadColumns::One(_) => {
            // Multiple `build` inputs: `std/inference` checks against `input_columns` of the
            // connected port.
        }
    }
    Ok(())
}

/// Checks every declared Parquet `dataset`/`features` output in `drafts` and returns their Arrow
/// schemas by port name.
pub(crate) fn check_parquet_outputs(
    cfg: &ExternalConfig,
    drafts: &mallops_core::OutputDrafts,
) -> Result<BTreeMap<String, SchemaRef>, Error> {
    let mut schemas = BTreeMap::new();
    for (port, spec) in &cfg.outputs {
        if !matches!(spec.kind(), ArtifactKind::Dataset | ArtifactKind::Features)
            || spec.format() != Some("parquet")
        {
            continue;
        }
        let Some(draft) = drafts.get(port) else {
            continue;
        };
        if draft.manifest.format != "parquet" {
            return Err(Error::Runtime(format!(
                "output `{port}`: expected format `parquet`, got `{}`",
                draft.manifest.format
            )));
        }
        let file = match &draft.payload {
            DraftPayload::File(path)
                if path.file_name().and_then(|n| n.to_str()) == Some(DATA_FILE) =>
            {
                path.clone()
            }
            DraftPayload::Dir(dir) => dir.join(DATA_FILE),
            _ => {
                return Err(Error::Runtime(format!(
                    "output `{port}`: Parquet output must hold `{DATA_FILE}`"
                )));
            }
        };
        let schema = parquet_schema(&file).map_err(|e| {
            Error::Runtime(format!(
                "output `{port}`: `{DATA_FILE}` is not a readable Parquet file: {e}"
            ))
        })?;
        schemas.insert(port.clone(), schema);
    }
    Ok(schemas)
}

/// When `with.target` is set, requires that it appears in at least one Parquet input or output
/// (catching typos that would otherwise leak into inference requirements).
///
/// Checked only if the schema of every one of the `inputs` connected ports and of every `dataset`
/// or `features` output is known: the target may be in one that mallops cannot read.
pub(crate) fn check_target_in_schemas(
    target: Option<&str>,
    inputs: usize,
    drafts: &mallops_core::OutputDrafts,
    input_schemas: &BTreeMap<String, SchemaRef>,
    output_schemas: &BTreeMap<String, SchemaRef>,
) -> Result<(), Error> {
    let Some(target) = target else {
        return Ok(());
    };
    let tabular = drafts.iter().filter(|(_, d)| {
        matches!(
            d.manifest.kind,
            ArtifactKind::Dataset | ArtifactKind::Features
        )
    });
    if input_schemas.is_empty() && output_schemas.is_empty()
        || input_schemas.len() < inputs
        || output_schemas.len() < tabular.count()
    {
        return Ok(());
    }
    let found = input_schemas
        .values()
        .chain(output_schemas.values())
        .any(|schema| schema.field_with_name(target).is_ok());
    if !found {
        return Err(Error::Runtime(format!(
            "with.target: column `{target}` is in no input nor output"
        )));
    }
    Ok(())
}

/// Columns of `schema` sorted by name, without `target`, and whether all of them have a type that
/// `step.json` can describe; the others are left out with a warning.
fn step_columns(port: &str, schema: &SchemaRef, target: Option<&str>) -> (Vec<Column>, bool) {
    let mut cols = Vec::new();
    let mut complete = true;
    for field in schema.fields() {
        if target == Some(field.name().as_str()) {
            continue;
        }
        if let Some(ty) = ColumnType::from_data_type(field.data_type()) {
            cols.push(Column {
                name: field.name().clone(),
                ty,
            });
        } else {
            complete = false;
            tracing::warn!(
                port = %port,
                column = %field.name(),
                data_type = %field.data_type(),
                "step.json cannot describe this column: unsupported Arrow type"
            );
        }
    }
    cols.sort_by(|a, b| a.name.cmp(&b.name));
    (cols, complete)
}

/// `input_columns` of `step.json`, by port.
fn build_input_columns(
    input_schemas: &BTreeMap<String, SchemaRef>,
    target: Option<&str>,
) -> BTreeMap<String, Vec<Column>> {
    input_schemas
        .iter()
        .map(|(port, schema)| (port.clone(), step_columns(port, schema, target).0))
        .collect()
}

/// `output_columns` of `step.json`: `Some` if there is at least one Parquet `dataset`/`features`
/// output and all have the same columns, fully described; `None` (`null`) otherwise.
fn build_output_columns(
    output_schemas: &BTreeMap<String, SchemaRef>,
    target: Option<&str>,
) -> Option<Vec<Column>> {
    let mut common = None;
    for (port, schema) in output_schemas {
        let (cols, complete) = step_columns(port, schema, target);
        if !complete || common.as_ref().is_some_and(|prev| *prev != cols) {
            return None;
        }
        common = Some(cols);
    }
    common
}

/// Recursively validates that `dir` contains only real directories and regular files (no symlinks
/// or special files).
fn check_state_tree(dir: &Path, prefix: &str) -> Result<(), Error> {
    for entry in fs::read_dir(dir).map_err(io_err(dir))? {
        let entry = entry.map_err(io_err(dir))?;
        let path = entry.path();
        let name = entry.file_name();
        let rel = if prefix.is_empty() {
            name.to_string_lossy().into_owned()
        } else {
            format!("{prefix}/{}", name.to_string_lossy())
        };
        let meta = fs::symlink_metadata(&path).map_err(io_err(&path))?;
        if meta.file_type().is_symlink() {
            return Err(Error::Runtime(format!(
                "{STATE_DIR}/{rel}: symlinks are not allowed in `{STATE_DIR}/`"
            )));
        }
        if meta.is_dir() {
            check_state_tree(&path, &rel)?;
        } else if !meta.is_file() {
            return Err(Error::Runtime(format!(
                "{STATE_DIR}/{rel}: special files are not allowed in `{STATE_DIR}/`"
            )));
        }
    }
    Ok(())
}

#[derive(Serialize)]
struct StepJson<'a> {
    v: u32,
    config: &'a Value,
    input_columns: BTreeMap<String, Vec<Column>>,
    output_columns: Option<Vec<Column>>,
}

/// Builds the deterministic `step` output (`transform`, format `dir`, flavor `mallops-rows`) in a
/// fresh directory inside `workdir`.
///
/// Writes `step.json`, writes `files/` from the bytes read before starting the script (never the
/// working `files/` directory), and moves `workdir/state/` into it after verifying no symlinks or
/// special files are present.
pub(crate) fn build_step(
    workdir: &Path,
    config: &Value,
    target: Option<&str>,
    files: &BTreeMap<RelPath, Vec<u8>>,
    input_schemas: &BTreeMap<String, SchemaRef>,
    output_schemas: &BTreeMap<String, SchemaRef>,
) -> Result<OutputDraft, Error> {
    let state_src = workdir.join(STATE_DIR);
    let state_meta = fs::symlink_metadata(&state_src).map_err(|e| {
        Error::Runtime(format!(
            "`{STATE_DIR}` must remain a directory after the command runs: {e}"
        ))
    })?;
    if !state_meta.is_dir() {
        return Err(Error::Runtime(format!(
            "`{STATE_DIR}` must remain a directory (links and files are not allowed)"
        )));
    }
    check_state_tree(&state_src, "")?;

    let step_dir = workdir.join(STEP_STAGING_DIR);
    fs::create_dir(&step_dir).map_err(io_err(&step_dir))?;

    let doc = StepJson {
        v: 1,
        config,
        input_columns: build_input_columns(input_schemas, target),
        output_columns: build_output_columns(output_schemas, target),
    };
    // Through `Value` so all nested JSON object keys are sorted deterministically.
    let canonical =
        serde_json::to_value(&doc).map_err(|e| Error::Runtime(format!("{STEP_FILE}: {e}")))?;
    let step_json = step_dir.join(STEP_FILE);
    fs::write(&step_json, canonical.to_string().as_bytes()).map_err(io_err(&step_json))?;

    write_files(&step_dir.join(FILES_DIR), files, false)?;
    fs::rename(&state_src, step_dir.join(STATE_DIR)).map_err(io_err(&state_src))?;

    let manifest = Manifest::new(ArtifactKind::Transform, "dir").with_flavor(ROWS_FLAVOR);
    Ok(OutputDraft::new(manifest, DraftPayload::Dir(step_dir)))
}
