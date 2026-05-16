# Agent instructions — adamaton-evolve

> **🚫 BLOCKING — never commit to `main` directly.** Adamaton's pre-commit hook hard-rejects commits to `main`/`master` from the canonical checkout. Always start with:
> ```bash
> cd /thearray/git/Adamaton && bin/adam claim 'evolve'/<task>
> ```
> This creates a worktree on a feature branch where you can work freely. If you accidentally edited main, run `bin/adam rescue` from the umbrella to recover. See [umbrella CLAUDE.md](../CLAUDE.md) for the full agent workflow.

Evolutionary mutation loop + workflow runtime. Two Go modules (`evolve/`, `workflow-builder/`) + a Python KernelBench evaluator.

## Before you edit

From the umbrella:

```bash
bin/adam claim evolve/<task>
```

## Build / test

```bash
cd evolve           && go build ./... && go test ./...
cd workflow-builder && go build ./... && go test ./...

# Python evaluator
cd evolve/evaluator/kernel && uv pip install -e . && pytest
```

From the umbrella, `go build ./...` covers both Go modules via `go.work`.

## Gotchas

- **`evo-worker` lives on `blackwell`** — KernelBench evals need CUDA. Workstation dev runs `evo-cli` with a mock evaluator. See the global memory `plan_evo_evolutionary_developer.md` for the full multi-phase plan.
- **Dual-target kernel eval via RemoteHost ssh** (recent commit `86e6208` in the legacy evo monorepo, brought over) — the evaluator can target a remote host over SSH for cross-arch builds. Make sure ssh keys are trusted both directions before adding new targets.
- **`evolve.programs` + `evolve.runs` are the source of truth** for the dashboard `/evo` page. Schema changes here need a coordinated dashboard `apiserver` bump.
- **Workflow-builder has 19 built-in plugin categories** under `plugins/builtin/`. Adding a new node category means writing a Go package there + registering it in `pluginloader/`.
- **n8n bridge** (`workflow-builder/plugins/n8n-bridge/`) shells out to n8n nodes — don't import any of their JS code in-process, keep the subprocess boundary clean.
- **Migrations**: `workflow-builder/cmd/migrate-registry/` is one-shot; the runtime does not auto-migrate on start.
- **No HTTP server** — evolve communicates with the dashboard via Postgres rows and with deepresearch via shared `evo.insights` writes. Don't add a stray API server without ARCHITECTURE.md edits.

## Universal rules

See `../CLAUDE.md` in the umbrella.
