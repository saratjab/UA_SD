# WaterManagement (SD 26/27) - notes for Claude Code

- **Never commit or push.** The team commits and pushes themselves.
- Python project; run tests with `WM_CA_LOCATION=secrets/pki/ca.crt .venv/bin/python -m pytest -q`
  (pytest is not in `requirements.txt`; install it separately. Without `WM_CA_LOCATION`, five Monitor config tests fail).
- Components: `WM_Central/` (Central, SQLite, Kafka, admin API and API_Central), `WM_WS/WM_WS_M` (Monitor),
  `WM_WS/WM_WS_E` (Engine), `WM_FO/` (Field Operator), `WM_Registry/` (station registration, runs inside Central), `WM_W/` (weather office),
  `WM_Front/` (Node.js dashboard, the only web interface to Central), shared code in `common/` (socket protocol
  `<STX>D<ETX><LRC>`, Kafka contract/transport, web consoles in `common/web/`).
- AI prompts used for development live in `prompts/` (required by the course); add a file there for new AI-assisted work.

## graphify

This project has a knowledge graph at graphify-out/ with god nodes, community structure, and cross-file relationships.

Rules:
- When graphify-out/graph.json exists, use the graph before your first grep, search or source-file read for a codebase question, and put this rule in every subagent prompt that explores code. For a precise structural lookup, run a terse `file:line` command — `graphify def NAME`, `graphify callers NAME` / `graphify callees NAME` (add `--depth 3` for callers of callers), `graphify chain FROM TO`, `graphify importers FILE`, `graphify tests NAME`, or `graphify outline FILE`; `callers` already cross-checks with rg, so do not grep again to confirm. Use `graphify query "<question>"` for a broad question about how a feature spans files. Read raw files only for the lines these commands point to. Use `graphify path "<A>" "<B>"` for relationships and `graphify explain "<concept>"` for focused concepts. When the answer is under a Markdown heading, `graphify section "<heading>"` prints that section's text, so the .md need not be opened. These return a scoped subgraph, usually much smaller than GRAPH_REPORT.md or raw grep output.
- If graphify-out/wiki/index.md exists, use it for broad navigation instead of raw source browsing.
- Read graphify-out/GRAPH_REPORT.md only for broad architecture review or when query/path/explain do not surface enough context.
- After modifying code, run `graphify update .` to keep the graph current (AST-only, no API cost).
- A committed graphify-out/graph.json is rewritten whole on every build, so a large diff to it in a pull request is expected. Do not flag it as churn or suggest skipping the graph rebuild or its hooks.
