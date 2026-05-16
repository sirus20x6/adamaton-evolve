# adamomaton-evolve

Evolutionary code-mutation loop. Two Go modules: `evolve/` (the mutation/eval/select loop + KernelBench evaluator) and `workflow-builder/` (the visual workflow definition + runtime + 19 built-in plugin nodes).

## Layout

| Dir | Purpose |
|---|---|
| `evolve/` | Mutation loop module |
| `evolve/cmd/evo-cli/` | CLI for one-shot evolve runs |
| `evolve/cmd/evo-worker/` | Temporal worker that drives long-running evolutions (e.g. KernelBench evals on blackwell) |
| `evolve/activities/` | Temporal activities (mutate, evaluate, score, promote) |
| `evolve/workflows/` | Temporal workflow definitions |
| `evolve/evaluator/kernel/` | Python KernelBench evaluator (pyproject + tasks + `run.py`) |
| `evolve/store/` | Postgres persistence — `evo.programs`, `evo.runs` |
| `workflow-builder/` | Workflow runtime module |
| `workflow-builder/cmd/worker/` | Temporal worker that executes workflows |
| `workflow-builder/cmd/migrate-registry/` | One-shot DB migration for the workflow registry |
| `workflow-builder/cmd/n8n-import/` | Import n8n JSON exports into the native format |
| `workflow-builder/cmd/workflow-ui-demo/` | Local UI demo for workflow authoring |
| `workflow-builder/plugins/builtin/` | 19 built-in node categories (action, architecture, build, compliance, cpp, data, devops, docs, go, etc.) |
| `workflow-builder/plugins/n8n-bridge/` | Adapter that lets n8n nodes run inside our runtime |
| `workflow-builder/executor/`, `activityregistry/`, `pluginloader/`, `wfvalidate/`, `workflowstore/` | Runtime guts |

## Build

```bash
cd evolve           && go build ./...
cd workflow-builder && go build ./...

# KernelBench evaluator (Python)
cd evolve/evaluator/kernel && uv pip install -e .  # uses pyproject.toml
```

From the umbrella, `go build ./...` covers both Go modules via `go.work`.

## Test

```bash
cd <module> && go test ./...
```

## Dev DSN / endpoints

- Postgres: `postgres://evo:evo@localhost:5432/evo` (writes to `evo.programs`, `evo.runs`)
- Temporal: `localhost:7233`
- No HTTP server of its own — `platform.dashboard` reads `evo.programs` / `evo.runs` for the `/evo` page

## Where this fits

`evo-worker` runs on the `blackwell` GPU host (KernelBench evals need CUDA). The loop writes to `evo.insights` shared with `deepresearch`. The dashboard reads everything via Postgres for the `/evo` page (no HTTP from evolve out). Depends on `adamomaton-core`. See `docs/ARCHITECTURE.md` in the umbrella.
