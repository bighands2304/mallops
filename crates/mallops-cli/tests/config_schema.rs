//! `config_schema` of the standard blocks (#240): every `with:` of the example pipelines and of
//! the cases in `tests/config_schema/<block>.json` (block id without `std/`) validates against the
//! schema `blocks list --json` publishes; the cases' `invalid` entries, and every `valid` case
//! with an unknown key added, are rejected. Every `std/` block publishes one and has a case file.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

use mallops_core::config::PipelineConfig;
use serde_json::{Value, json};

const BIN: &str = env!("CARGO_BIN_EXE_mallops");

/// Published `config_schema` of every block, by id (`null` when the block has none).
fn schemas() -> BTreeMap<String, Value> {
    let out = Command::new(BIN)
        .args(["blocks", "list", "--json"])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let blocks: Vec<Value> = serde_json::from_slice(&out.stdout).unwrap();
    blocks
        .into_iter()
        .map(|b| {
            (
                b["id"].as_str().unwrap().to_owned(),
                b["config_schema"].clone(),
            )
        })
        .collect()
}

fn repo() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

/// Minimal JSON Schema check for the keywords schemars emits for our config types.
///
/// Panics on a keyword it does not know, so a new one cannot pass unchecked.
// ponytail: subset validator, swap for the `jsonschema` crate if third-party schemas need it.
fn check(s: &Value, v: &Value, at: &str) -> Result<(), String> {
    let Some(s) = s.as_object() else {
        return if s == &Value::Bool(true) {
            Ok(())
        } else {
            Err(format!("{at}: not allowed"))
        };
    };
    let is = |t: &Value| match t.as_str().unwrap() {
        "null" => v.is_null(),
        "boolean" => v.is_boolean(),
        "string" => v.is_string(),
        "number" => v.is_number(),
        "integer" => v.is_i64() || v.is_u64(),
        "array" => v.is_array(),
        "object" => v.is_object(),
        t => panic!("{at}: unknown type `{t}`"),
    };
    let hits = |b: &Value| {
        b.as_array()
            .unwrap()
            .iter()
            .filter(|b| check(b, v, at).is_ok())
            .count()
    };
    let num = |a: &Value| a.as_f64().unwrap();
    let len = |a: &Value| a.as_u64().unwrap();
    for (k, a) in s {
        let ok = match k.as_str() {
            "$schema" | "title" | "description" | "default" | "format" | "examples" => true,
            "type" => a.as_array().map_or_else(|| is(a), |ts| ts.iter().any(is)),
            "enum" => a.as_array().unwrap().contains(v),
            "const" => a == v,
            "anyOf" => hits(a) > 0,
            "oneOf" => hits(a) == 1,
            "minimum" => v.as_f64().is_none_or(|n| n >= num(a)),
            "maximum" => v.as_f64().is_none_or(|n| n <= num(a)),
            "exclusiveMinimum" => v.as_f64().is_none_or(|n| n > num(a)),
            "exclusiveMaximum" => v.as_f64().is_none_or(|n| n < num(a)),
            "minLength" => v
                .as_str()
                .is_none_or(|t| t.chars().count() as u64 >= len(a)),
            "maxLength" => v
                .as_str()
                .is_none_or(|t| t.chars().count() as u64 <= len(a)),
            "minItems" => v.as_array().is_none_or(|x| x.len() as u64 >= len(a)),
            "maxItems" => v.as_array().is_none_or(|x| x.len() as u64 <= len(a)),
            "required" => v.as_object().is_none_or(|o| {
                a.as_array()
                    .unwrap()
                    .iter()
                    .all(|k| o.contains_key(k.as_str().unwrap()))
            }),
            "items" => {
                for (i, x) in v.as_array().into_iter().flatten().enumerate() {
                    check(a, x, &format!("{at}[{i}]"))?;
                }
                true
            }
            "properties" => {
                for (k, x) in v.as_object().into_iter().flatten() {
                    if let Some(p) = a.get(k) {
                        check(p, x, &format!("{at}.{k}"))?;
                    }
                }
                true
            }
            "additionalProperties" => {
                for (k, x) in v.as_object().into_iter().flatten() {
                    if s.get("properties").and_then(|p| p.get(k)).is_none() {
                        check(a, x, &format!("{at}.{k}"))?;
                    }
                }
                true
            }
            k => panic!("{at}: unsupported schema keyword `{k}`"),
        };
        if !ok {
            return Err(format!("{at}: `{k}` {a} rejects {v}"));
        }
    }
    Ok(())
}

#[test]
fn config_schema_validator_self_check() {
    let s = json!({
        "type": "object", "additionalProperties": false, "required": ["a"],
        "properties": {
            "a": { "type": "integer", "minimum": 1 },
            "b": { "anyOf": [{ "type": "string", "minLength": 1 }, { "type": "null" }] },
            "c": { "type": "array", "items": { "enum": ["x", "y"] } },
        }
    });
    for ok in [
        json!({"a": 1}),
        json!({"a": 2, "b": "s", "c": ["x"]}),
        json!({"a": 1, "b": null}),
    ] {
        assert_eq!(check(&s, &ok, "with"), Ok(()), "{ok}");
    }
    for bad in [
        json!({}),
        json!({"a": 0}),
        json!({"a": 1.5}),
        json!({"a": 1, "b": ""}),
        json!({"a": 1, "c": ["z"]}),
        json!({"a": 1, "d": 1}),
        json!(null),
    ] {
        assert!(check(&s, &bad, "with").is_err(), "{bad}");
    }
}

#[test]
fn config_schema_accepts_examples_and_cases() {
    let schemas = schemas();
    let valid = |id: &str, with: &Value, origin: &str| {
        let schema = &schemas[id];
        if let Err(e) = check(schema, with, "with") {
            panic!("{origin}: {id}: valid `with:` rejected: {e}");
        }
    };
    let mut examples: Vec<_> = fs::read_dir(repo().join("examples"))
        .unwrap()
        .map(|d| d.unwrap().path())
        .filter(|d| d.is_dir())
        .flat_map(|d| fs::read_dir(d).unwrap())
        .map(|f| f.unwrap().path())
        .filter(|p| {
            let name = p.file_name().unwrap().to_string_lossy();
            name.starts_with("mallops") && name.ends_with(".yaml")
        })
        .collect();
    examples.sort();
    assert!(examples.len() >= 6, "{examples:?}");
    for path in &examples {
        let cfg = PipelineConfig::from_yaml_file(path, &|_| None).unwrap();
        for (node, b) in &cfg.blocks {
            let id = b.r#use.to_string();
            if schemas.contains_key(&id) {
                valid(&id, &b.with, &format!("{}: {node}", path.display()));
            }
        }
    }
    for (id, cases) in cases() {
        for (i, with) in cases["valid"].as_array().unwrap().iter().enumerate() {
            valid(&id, with, &format!("case valid[{i}]"));
        }
    }
}

/// The case files, by block id.
fn cases() -> BTreeMap<String, Value> {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/config_schema");
    fs::read_dir(dir)
        .unwrap()
        .map(|f| f.unwrap().path())
        .filter(|p| p.extension().is_some_and(|e| e == "json"))
        .map(|p| {
            let id = format!("std/{}", p.file_stem().unwrap().to_string_lossy());
            let doc: Value = serde_json::from_str(&fs::read_to_string(&p).unwrap()).unwrap();
            assert!(
                doc["valid"].as_array().is_some_and(|v| !v.is_empty()),
                "{id}: no valid case"
            );
            (id, doc)
        })
        .collect()
}

#[test]
fn config_schema_rejects_invalid_cases_and_unknown_keys() {
    let schemas = schemas();
    for (id, cases) in cases() {
        let schema = schemas
            .get(&id)
            .unwrap_or_else(|| panic!("{id}: no such block"));
        for (i, with) in cases["invalid"]
            .as_array()
            .into_iter()
            .flatten()
            .enumerate()
        {
            assert!(
                check(schema, with, "with").is_err(),
                "{id}: invalid[{i}] accepted: {with}"
            );
        }
        let mut with = cases["valid"][0].clone();
        if let Some(o) = with.as_object_mut() {
            o.insert("not_a_key".into(), json!(1));
            assert!(
                check(schema, &with, "with").is_err(),
                "{id}: unknown key accepted"
            );
        }
    }
}

#[test]
fn config_schema_is_published_by_every_std_block_with_cases() {
    let cases = cases();
    let std: Vec<_> = schemas()
        .into_iter()
        .filter(|(id, _)| id.starts_with("std/"))
        .collect();
    assert!(std.len() >= 16, "{std:?}");
    for (id, schema) in std {
        assert!(schema.is_object(), "{id}: config_schema is {schema}");
        assert!(
            cases.contains_key(&id),
            "{id}: no tests/config_schema case file"
        );
    }
}

#[test]
fn config_schema_has_no_rustdoc_links() {
    for (id, schema) in schemas() {
        let text = schema.to_string();
        assert!(!text.contains("[`"), "{id}: rustdoc link in config_schema");
    }
}
