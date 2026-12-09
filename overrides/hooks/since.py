"""MkDocs hook: "New in vX.Y.Z" / "Added in vX.Y.Z" badges (see CONTRIBUTING.md).

Section marker, right under a heading:  <!-- md:since 0.2.0 -->
Whole page: front matter `since: 0.2.0` (badge goes under the H1).
since >= last stable tag -> "New in" (and page status `new`), else "Added in".
No git or no stable tag -> no reference: everything is "New".
Self-check: python3 overrides/hooks/since.py
"""
import re
import subprocess

MARKER = re.compile(r"^([ \t]*)<!-- md:since (\d+(?:\.\d+)*) -->[ \t]*$", re.M)
H1 = re.compile(r"^# .*$", re.M)
_ref = "unset"


def parse(v):
    return tuple(int(p) for p in v.split("."))


def reference():
    """Last stable tag without the leading v, or None."""
    global _ref
    if _ref == "unset":
        try:
            tag = subprocess.run(
                ["git", "describe", "--tags", "--abbrev=0", "--exclude", "*-*"],
                capture_output=True, text=True, check=True,
            ).stdout.strip()
            _ref = tag.lstrip("v") or None
        except (OSError, subprocess.CalledProcessError):
            _ref = None
    return _ref


def is_new(since, ref):
    return ref is None or parse(since) >= parse(ref)


def badge(since, ref):
    new = is_new(since, ref)
    cls, label = ("md-since md-since--new", "New in") if new else ("md-since", "Added in")
    return f'<span class="{cls}">{label} v{since}</span>'


def render(markdown, meta, ref):
    """Return (markdown, is_new_page)."""
    markdown = MARKER.sub(lambda m: m.group(1) + badge(m.group(2), ref), markdown)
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
    assert parse("0.10.0") > parse("0.9.0") and parse("0.2.0") >= parse("0.2.0")
    assert is_new("0.2.0", "0.1.0") and is_new("0.1.0", "0.1.0") and not is_new("0.1.0", "0.2.0")
    assert is_new("0.1.0", None)
    assert badge("0.2.0", "0.1.0") == '<span class="md-since md-since--new">New in v0.2.0</span>'
    assert badge("0.2.0", "0.3.0") == '<span class="md-since">Added in v0.2.0</span>'
    md, new = render("# T\n\n## S\n<!-- md:since 0.2.0 -->\ntext\n", {}, "0.1.0")
    assert "New in v0.2.0" in md and "md:since" not in md and not new
    md, new = render("# T\n\nbody\n", {"since": "0.2.0"}, "0.1.0")
    assert md.startswith("# T\n\n<span") and new
    md, new = render("# T\n\nbody\n", {"since": "0.2.0"}, "0.3.0")
    assert "Added in v0.2.0" in md and not new
    print("ok; reference =", reference())
