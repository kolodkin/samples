# Project Structure

Each example project is a standalone directory containing a nested Python package with the same name:

```
example_projects/<name>/
├── <name>/              # Python package (runnable via `python -m <name>`)
│   ├── __init__.py      # Main logic: @job/@task definitions or standalone async workflow (split past ~300 lines)
│   ├── __main__.py      # Entry point for `python -m <name>`
│   ├── report.py        # Report rendering (rich tables, Object.markdown(), or print)
│   └── pyproject.toml   # Extra dependencies not in aaiclick core (optional)
├── <name>.sh            # Shell runner: sets env vars, calls python -m, manages workers
├── README.md            # Title, description, how to run (see README Convention below)
└── SPEC.md              # Optional — technical details, tradeoffs, per-library optimizations
```

- The nested `<name>/` folder is the Python package — the outer folder is the project directory
- When `__init__.py` grows past ~300 lines, split it: tasks move to modules by phase or concern (e.g. `training.py`, `inference.py`, a shared-helpers module), and `__init__.py` keeps the module docstring, the `@job` function and the imports it needs, so `<name>.<job_func>` stays the job path (see `eurosat-scenes/eurosat_scenes/`)
- `__main__.py` imports and calls `main()` from `__init__.py`
- `<name>.sh` is the user-facing entry point — `cd`s to its own directory, runs `python -m <name>`
- Shell scripts use `PYTHON="${PYTHON:-uv run python}"` for dual-mode support (monorepo or standalone)
- Orchestration projects support exactly **one** deployment mode, named in the `.sh` header and README:
  - **Local**: `unset AAICLICK_CH_URL AAICLICK_SQL_URL`, `python -m aaiclick setup`, then `python -m <name> "$@"` (inline `ajob_test`)
  - **Distributed**: default the two URLs, call `../claudeai/setup_aaiclick`, start `background` + `execution-worker`, then `python -m aaiclick run-job <name>.<job_func> --progress "$@"`
  - No custom flag parsing or poll loops — callers pass job kwargs as `--set KEY=VALUE` (JSON-typed)
- Each example project should have a `report.py` file containing final report printout logic
- The `@job` function returns the terminal task directly (e.g. `return report`) — the framework auto-discovers all upstream tasks via the dependency graph; `report.py` is only responsible for the printout
- Always prefer `Object.markdown()` for rendering tables in `report.py` — avoid custom table rendering logic

## README Convention

Each example project MUST have a `README.md` with exactly this structure:

```markdown
Project Title
---

One-paragraph description of what the project does and which aaiclick features it demonstrates.

\```bash
./<name>.sh
\```
```

- **Title**: setext heading (underline with `---`)
- **Description**: one paragraph, concise — what it does, what data it uses
- **Run command**: bash code block with shell script invocation, plus any flags or env vars if applicable
- No additional sections or headings — keep it minimal

READMEs are included in the docs site via `docs/example_projects.md` using `pymdownx.snippets`.

## SPEC.md (optional)

Add a `SPEC.md` next to `README.md` when a project has technical details worth recording but that don't fit the minimal README convention — e.g. operations catalog, measurement methodology, per-library optimizations, schema choices, performance tradeoffs. Keep README minimal; let SPEC.md carry depth.

## Response Style (shortify)

Apply devpowers shortify principles to your own chat responses:

- Cut wordiness: no filler ("It is important to note that", "In order to"), no restating the question, no summarizing what you just said.
- Kill redundancy: say each thing once; don't echo code or file content already shown.
- Prefer short bullet lists over paragraphs for enumerable facts.
- Skip preamble and closing pleasantries; lead with the answer.
