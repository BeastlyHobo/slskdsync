#!/usr/bin/env python3
"""Syntax-check the inline JavaScript of Jinja templates with `node --check`.

Usage: check_template_js.py [template.html ...]   (default: app/templates/*.html)

Jinja tags are neutralised first ({{ expr }} -> null, {% tag %} and {# #} -> blank),
and every script keeps its original line number, so node's errors point at the
real line in the template. Exit code 1 if any script fails.
"""
import glob
import re
import subprocess
import sys
import tempfile

SCRIPT = re.compile(r"<script\b([^>]*)>(.*?)</script>", re.S | re.I)


def blank(m):
    return "\n" * m.group(0).count("\n")


def neutralise(js):
    js = re.sub(r"\{#.*?#\}", blank, js, flags=re.S)
    js = re.sub(r"\{%.*?%\}", blank, js, flags=re.S)
    return re.sub(r"\{\{.*?\}\}", lambda m: "null" + blank(m), js, flags=re.S)


def check(path):
    src = open(path, encoding="utf-8").read()
    ok = True
    for m in SCRIPT.finditer(src):
        attrs = m.group(1)
        if "src=" in attrs or ("type=" in attrs and "javascript" not in attrs and "module" not in attrs):
            continue
        line = src.count("\n", 0, m.start(2))
        with tempfile.NamedTemporaryFile("w", suffix=".js", encoding="utf-8") as f:
            f.write("\n" * line + neutralise(m.group(2)))
            f.flush()
            r = subprocess.run(["node", "--check", f.name], capture_output=True, text=True)
        if r.returncode:
            ok = False
            print(f"FAIL {path} (script at line {line + 1})\n{r.stderr.replace(f.name, path)}", file=sys.stderr)
    return ok


if __name__ == "__main__":
    paths = sys.argv[1:] or sorted(glob.glob("app/templates/*.html"))
    results = [check(p) for p in paths]
    print(f"{sum(results)}/{len(results)} templates OK")
    sys.exit(0 if all(results) else 1)
