"""MkDocs hook: "New in" / "Added in" / "Changed in vX.Y.Z" badges (see CONTRIBUTING.md).

Markers <!-- md:since 0.2.0 --> and <!-- md:changed 0.2.0 -->: on their own line under a
heading, or inline (e.g. in a list item).
Whole page: front matter `since: 0.2.0` (badge goes under the H1).
since >= last stable tag, compared on X.Y (docs are published per minor) -> "New in"
(and page status `new`), else "Added in"; `changed` is highlighted under the same rule.
No git or no stable tag -> no reference: everything is "New".
Self-check: python3 overrides/hooks/since.py
"""
import functools
import re
import subprocess
from pathlib import Path

MARKER = re.compile(r"<!-- md:(since|changed) (\d+(?:\.\d+)*) -->")
H1 = re.compile(r"^# .*$", re.M)


def parse(v):
    return tuple(int(p) for p in v.split("."))[:2]


@functools.cache
def reference():
    """Last stable tag without the leading v, or None."""
    try:
        tag = subprocess.run(
            ["git", "describe", "--tags", "--abbrev=0", "--match", "v[0-9]*", "--exclude", "*-*"],
            capture_output=True, text=True, check=True, cwd=Path(__file__).parent,
        ).stdout.strip()
    except (OSError, subprocess.CalledProcessError):
        return None
    return tag.lstrip("v") or None


def is_new(since, ref):
    return ref is None or parse(since) >= parse(ref)


def badge(since, ref, kind="since"):
    new = is_new(since, ref)
    if kind == "changed":
        cls, label = ("md-since md-since--changed", "Changed in") if new else ("md-since", "Changed in")
    else:
        cls, label = ("md-since md-since--new", "New in") if new else ("md-since", "Added in")
    return f'<span class="{cls}">{label} v{since}</span>'


def render(markdown, meta, ref):
    """Return (markdown, is_new_page)."""
    markdown = MARKER.sub(lambda m: badge(m.group(2), ref, m.group(1)), markdown)
    page_new = False
    since = meta.get("since")
    if since:
        since = str(since)
        page_new = is_new(since, ref)
        markdown = H1.sub(lambda m: f"{m.group(0)}\n\n{badge(since, ref)}", markdown, count=1)
    return markdown, page_new


def on_page_markdown(markdown, page, config, files):
    markdown, page_new = render(markdown, page.meta, reference())
    if page_new:
        page.meta["status"] = "new"
    return markdown


if __name__ == "__main__":
    assert parse("0.10.0") > parse("0.9.0") and parse("0.2.0") >= parse("0.2.1") and parse("0.2") == parse("0.2.0")
    assert is_new("0.2.0", "0.1.0") and is_new("0.1.0", "0.1.0") and not is_new("0.1.0", "0.2.0")
    assert is_new("0.1.0", None)
    md, _ = render("- **A:** <!-- md:since 0.2.0 --> text\n", {}, "0.1.0")
    assert md == '- **A:** <span class="md-since md-since--new">New in v0.2.0</span> text\n'
    assert badge("0.2.0", "0.1.0") == '<span class="md-since md-since--new">New in v0.2.0</span>'
    assert badge("0.2.0", "0.3.0") == '<span class="md-since">Added in v0.2.0</span>'
    assert badge("0.2.0", "0.1.0", "changed") == '<span class="md-since md-since--changed">Changed in v0.2.0</span>'
    assert badge("0.2.0", "0.3.0", "changed") == '<span class="md-since">Changed in v0.2.0</span>'
    assert "Changed in v0.2.0" in render("x <!-- md:changed 0.2.0 --> y", {}, "0.1.0")[0]
    md, new = render("# T\n\n## S\n<!-- md:since 0.2.0 -->\ntext\n", {}, "0.1.0")
    assert "New in v0.2.0" in md and "md:since" not in md and not new
    md, new = render("# T\n\nbody\n", {"since": "0.2.0"}, "0.1.0")
    assert md.startswith("# T\n\n<span") and new
    md, new = render("# T\n\nbody\n", {"since": "0.2.0"}, "0.3.0")
    assert "Added in v0.2.0" in md and not new
    print("ok; reference =", reference())
