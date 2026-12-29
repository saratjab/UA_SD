# WaterManagement (SD 26/27) - notes for Claude Code

- **Never commit or push.** The team commits and pushes themselves.
- Python project; run tests with `.venv/bin/python -m pytest -q`.
- Components: `WM_Central/` (Central, SQLite, Kafka, admin web panel), `WM_WS/WM_WS_M` (Monitor),
  `WM_WS/WM_WS_E` (Engine), `WM_FO/` (Field Operator), shared code in `common/` (socket protocol
  `<STX>D<ETX><LRC>`, Kafka contract/transport, web consoles in `common/web/`).
- AI prompts used for development live in `prompts/` (required by the course); add a file there for new AI-assisted work.

## graphify

This project has a knowledge graph at graphify-out/ with god nodes, community structure, and cross-file relationships.
`graphify` is installed in the project venv: call it as `.venv/bin/graphify` (e.g. `.venv/bin/graphify query "..."`).
Its Claude Code hooks are in `.claude/settings.local.json` (machine-specific, not committed); re-create them on another machine with `.venv/bin/graphify claude install`.

Rules:
- When graphify-out/graph.json exists, run `graphify query "<question>"` before your first grep, search or source-file read for a codebase question, and put this rule in every subagent prompt that explores code. Read raw files only for lines the graph or an earlier read already located. Use `graphify path "<A>" "<B>"` for relationships and `graphify explain "<concept>"` for focused concepts. When the answer is under a Markdown heading, `graphify section "<heading>"` prints that section's text, so the .md need not be opened. These return a scoped subgraph, usually much smaller than GRAPH_REPORT.md or raw grep output.
- If graphify-out/wiki/index.md exists, use it for broad navigation instead of raw source browsing.
- Read graphify-out/GRAPH_REPORT.md only for broad architecture review or when query/path/explain do not surface enough context.
- After modifying code, run `graphify update .` to keep the graph current (AST-only, no API cost).
- A committed graphify-out/graph.json is rewritten whole on every build, so a large diff to it in a pull request is expected. Do not flag it as churn or suggest skipping the graph rebuild or its hooks.
