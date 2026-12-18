"""MkDocs hook: documentation badges and the release announcement (see CONTRIBUTING.md).

Markers, on their own line under a heading or inline (e.g. in a list item):
  <!-- md:since 0.2.0 -->       "New in v0.2.0" / "Added in v0.2.0"
  <!-- md:changed 0.2.0 -->     "Changed in v0.2.0"
  <!-- md:deprecated 0.2.0 -->  "Deprecated in v0.2.0"
  <!-- md:removed 0.3.0 -->     "Removed in v0.3.0"
  <!-- md:feature join -->      "Feature join" (+ "default"), checked against mallops-std's Cargo.toml
  <!-- md:experimental -->      "Experimental"
  {{ mallops.version }}         the workspace version from Cargo.toml (= last release on dev), also in code blocks
Whole page: front matter `since: 0.2.0` (badge goes under the H1, before any marker line there).
since/changed are highlighted when their X.Y is at or above the last stable tag's (docs are
published per minor; new pages also get the `new` status), and fade in later versions.
No git or no stable tag -> no reference: everything is highlighted.
The last stable tag also feeds the announcement bar (`config.extra.release`, overrides/main.html).
Self-check: python3 overrides/hooks/badges.py
"""
import functools
import re
import subprocess
import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
VERSIONED = re.compile(r"<!-- md:(since|changed|deprecated|removed) (\d+(?:\.\d+)*) -->")
FEATURE = re.compile(r"<!-- md:feature (\S+) -->")
EXPERIMENTAL = "<!-- md:experimental -->"
VERSION = "{{ mallops.version }}"
H1 = re.compile(r"^# .*\n(\n(?=<!-- md:))?", re.M)  # + a marker line right below, if any


def parse(v):
    return tuple(int(p) for p in v.split("."))[:2]


@functools.cache
def reference():
    """Last stable tag without the leading v, or None."""
    try:
        tag = subprocess.run(
            ["git", "describe", "--tags", "--abbrev=0", "--match", "v[0-9]*", "--exclude", "*-*"],
            capture_output=True, text=True, check=True, cwd=ROOT,
        ).stdout.strip()
    except (OSError, subprocess.CalledProcessError):
        return None
    return tag.lstrip("v") or None


@functools.cache
def version():
    """Workspace version in the root Cargo.toml: the last release on dev, the next one on release/*."""
    with open(ROOT / "Cargo.toml", "rb") as f:
        return tomllib.load(f)["workspace"]["package"]["version"]


@functools.cache
def std_features():
    """mallops-std public Cargo features and the `default` set (transitively)."""
    with open(ROOT / "crates/mallops-std/Cargo.toml", "rb") as f:
        features = tomllib.load(f)["features"]
    default, todo = set(), list(features["default"])
    while todo:
        f = todo.pop()
        if f in features and f not in default:
            default.add(f)
            todo += features[f]
    return {k for k in features if not k.startswith("_") and k != "default"}, default


def is_new(since, ref):
    return ref is None or parse(since) >= parse(ref)


def span(cls, text, title=None):
    c = f"md-badge md-badge--{cls}" if cls else "md-badge"
    t = f' title="{title}"' if title else ""
    return f'<span class="{c}"{t}>{text}</span>'


def badge(kind, version, ref):
    if kind == "since":
        return span("new", f"New in v{version}") if is_new(version, ref) else span("", f"Added in v{version}")
    if kind == "changed":
        return span("changed" if is_new(version, ref) else "", f"Changed in v{version}")
    return span(kind, f"{kind.capitalize()} in v{version}")


def feature(name, features):
    public, default = features
    if name not in public:
        raise ValueError(f"md:feature {name}: not a public mallops-std feature")
    text = f"Feature <code>{name}</code>" + (" · default" if name in default else "")
    return span("feature", text, "mallops-std Cargo feature")


def render(markdown, meta, ref, features):
    """Return (markdown, is_new_page)."""
    page_new = False
    since = meta.get("since")
    if since:
        since = str(since)
        page_new = is_new(since, ref)
        marker = f"<!-- md:since {since} -->"
        markdown = H1.sub(
            lambda m: m.group(0) + (f"{marker} " if m.group(1) else f"\n{marker}\n"), markdown, count=1
        )
    markdown = VERSIONED.sub(lambda m: badge(m.group(1), m.group(2), ref), markdown)
    markdown = FEATURE.sub(lambda m: feature(m.group(1), features), markdown)
    markdown = markdown.replace(
        EXPERIMENTAL, span("experimental", "Experimental", "May change in a minor release")
    )
    return markdown.replace(VERSION, version()), page_new


def on_config(config):
    config.extra["release"] = reference()
    return config


def on_page_markdown(markdown, page, config, files):
    markdown, page_new = render(markdown, page.meta, reference(), std_features())
    if page_new:
        page.meta["status"] = "new"
    return markdown


if __name__ == "__main__":
    F = ({"join", "ingest"}, {"ingest"})
    assert parse("0.10.0") > parse("0.9.0") and parse("0.2.0") >= parse("0.2.1") and parse("0.2") == parse("0.2.0")
    assert is_new("0.2.0", "0.1.0") and is_new("0.1.0", "0.1.0") and not is_new("0.1.0", "0.2.0")
    assert is_new("0.1.0", None)
    assert badge("since", "0.2.0", "0.1.0") == '<span class="md-badge md-badge--new">New in v0.2.0</span>'
    assert badge("since", "0.2.0", "0.3.0") == '<span class="md-badge">Added in v0.2.0</span>'
    assert badge("changed", "0.2.0", "0.1.0") == '<span class="md-badge md-badge--changed">Changed in v0.2.0</span>'
    assert badge("changed", "0.2.0", "0.3.0") == '<span class="md-badge">Changed in v0.2.0</span>'
    assert badge("deprecated", "0.2.0", "0.9.0") == '<span class="md-badge md-badge--deprecated">Deprecated in v0.2.0</span>'
    assert badge("removed", "0.3.0", None) == '<span class="md-badge md-badge--removed">Removed in v0.3.0</span>'
    assert "Feature <code>ingest</code> · default" in feature("ingest", F)
    assert "· default" not in feature("join", F)
    try:
        feature("nope", F)
        raise AssertionError("unknown feature must fail")
    except ValueError:
        pass
    md, _ = render("- **A:** <!-- md:since 0.2.0 --> text\n", {}, "0.1.0", F)
    assert md == '- **A:** <span class="md-badge md-badge--new">New in v0.2.0</span> text\n'
    md, new = render("# T\n\n## S\n<!-- md:since 0.2.0 -->\n<!-- md:experimental -->\n", {}, "0.1.0", F)
    assert "New in v0.2.0" in md and "Experimental" in md and "md:" not in md and not new
    md, new = render("# T\n\nbody\n", {"since": "0.2.0"}, "0.1.0", F)
    assert md.startswith("# T\n\n<span") and new
    md, _ = render("# T\n\n<!-- md:feature join -->\n\nbody\n", {"since": "0.2.0"}, "0.1.0", F)
    assert md.startswith('# T\n\n<span class="md-badge md-badge--new">New in v0.2.0</span> <span class="md-badge md-badge--feature"'), md
    md, new = render("# T\n\nbody\n", {"since": "0.2.0"}, "0.3.0", F)
    assert "Added in v0.2.0" in md and not new
    md, _ = render('mallops-core = "{{ mallops.version }}"', {}, None, F)
    assert md == f'mallops-core = "{version()}"' and re.fullmatch(r"\d+\.\d+\.\d+", version())
    public, default = std_features()
    assert "join" in public and "_ingest" not in public
    assert {"ingest", "ingest-csv", "preprocess-tabular"} <= default and "join" not in default
    for bad in ("_ingest", "train_smartcore"):
        try:
            render(f"<!-- md:feature {bad} -->", {}, None, (public, default))
            raise AssertionError(bad)
        except ValueError:
            pass
    print("ok; reference =", reference())
