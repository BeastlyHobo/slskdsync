---
name: template-js-check
description: Syntax-check the inline JavaScript in slskdsync's Jinja templates. Use after editing any app/templates/*.html file that contains a <script> block, or when asked to check template JS. Plain `node --check` fails on these files because of Jinja tags; this strips them first.
---

# template-js-check

Run from the repo root:

```bash
python3 .claude/skills/template-js-check/check_template_js.py                      # all templates
python3 .claude/skills/template-js-check/check_template_js.py app/templates/library.html
```

- Needs `node` on PATH. Exit code 1 and a `FAIL` block on any syntax error.
- Reported line numbers are the real line numbers in the template.
- `{{ expr }}` is replaced with `null`; `{% %}` and `{# #}` are blanked.

Limits: this is a syntax check only. It does not catch the attribute-quoting bugs
described in the `slskdsync-dev` skill (`onclick="fn(${JSON.stringify(x)})"`,
apostrophes in inline handlers), because those are valid JS inside a template
literal and only break in the rendered HTML. Review those by eye.
