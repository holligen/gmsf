# AGENTS.md — gmsf (Go Microservice Framework)

> **Purpose:** Operating manual for AI coding agents working on `github.com/holligen/gmsf`.  
> **Primary Goal:** Maximize engineering accuracy while minimizing token and turn expenditure via progressive context loading and strict single-source-of-truth boundaries.

---

## 1. Context Architecture (Single Source of Truth)

Do **not** duplicate content across docs. Each file owns one concern:

| File | Owns | Load Mode | Target Size |
| :--- | :--- | :--- | :--- |
| `AGENTS.md` | Agent workflow, routing rules, core engineering invariants | Auto-loaded (Tier 0) | < 120 lines |
| `Handoff.md` | Live session state, active slice, exact next steps | Always read first (Tier 0) | < 65 lines |
| `Roadmap.md` | Vertical-slice milestones, scope, exit criteria | On-demand (Tier 1) | < 130 lines |
| `Architecture.md` | System layers, package boundaries, dependency direction | On-demand (Tier 1) | < 120 lines |
| `Design.md` | Public APIs, interfaces, lifecycle contracts, data flows | On-demand / section (Tier 1) | Modular |
| `Decisions.md` | ADR index + rationale (*why* choices were made) | Index-first (Tier 1) | Append-only |
| `.agents/rules/*.md` | Scoped invariants (`trigger: glob` or `model_decision`) | Scoped / Progressive | < 40 lines each |
| `.agents/skills/<topic>/` | Distilled web-search findings, OS/library recipes, runbooks | Progressive (Tier 1/2) | < 100 lines (`SKILL.md`) |

---

## 2. Token- & Turn-Efficient Context Protocol

### Tier 0 — Cold Start (Turn 1)
1. **Do NOT re-read `AGENTS.md`** if your harness already injected it into system rules (`<user_rules>`). Read **only `Handoff.md`** first (plus any specific Tier 1 file `Handoff.md` directs you to load immediately).
2. If `.git` is initialized (check `Handoff.md` first), inspect state in the same turn: `git status -sb && git log -n 5 --oneline`.
3. **Route via Tier 1** before opening unrelated docs or scanning directories.

### Tier 1 — Task-Scoped Routing
| Task Type | Read | Skip |
| :--- | :--- | :--- |
| Start / resume active slice | `Handoff.md` + `Design.md` sections named in `Handoff.md` | Unrelated `Design.md` sections, full `Decisions.md` |
| Add new package / slice | `Architecture.md` + target `Design.md` section | Completed slice implementations unless integrating |
| Propose / question a trade-off | `Decisions.md` (lines 1–25 ADR Index first, then target ADR) | Unrelated ADRs |
| Bug fix / localized refactor | Target package + `*_test.go` + matching `.agents/skills/` | Architecture/Roadmap docs unless contract changes |
| External library / OS research | Matching `.agents/skills/` **before** any web search | Unrelated docs |
| End-of-session wrap-up | `Handoff.md` (overwrite), `Roadmap.md` (checkboxes), `.agents/` | Full codebase re-scan |

### Tier 2 — Targeted Discovery & Batching Law
- **Minimize turns, not just lines:** Every extra turn re-sends the full conversation context. Batch all independent `read_file`, `run_command`, and `edit_file`/`write_file` calls into parallel single-turn batches.
- **Direct read vs. two-step slice:** For compact docs (< 200 lines), read directly in one turn instead of spending an extra turn grepping headers. For large files (> 250 lines) or codebase searches, locate symbols first (`rg --files`, `rg -n "type Foo"`, `go doc ./pkg`) and read targeted line ranges.
- **Never re-read unchanged files** already in conversation context.
- **Check `.agents/skills/` before web search** and capture reusable findings afterward via the `knowledge-capture` skill.

---

## 3. Core Engineering Baseline (`github.com/holligen/gmsf`)

- **Toolchain & Module:** `go 1.27`, single root `go.mod` permanently, pure-Go dependencies only (zero CGO) supporting `linux`, `windows`, and `darwin`.
- **Idiomatic Go:** Explicit functional options (`gmsf.New(...)` / `app.New(...)`), consumer-defined narrow interfaces, `context.Context` first parameter, standard Go `error` wrapping (`%w`, `errors.Is`, `errors.As` — no custom error taxonomy), `*slog.Logger` + `*slog.LevelVar`.
- **Package Boundaries:** Foundation packages (`config`, `logging`, `health`) must never import `app`, `osservice`, `scheduler`, or `transport/*`.
- **Verification Batch:** Run in one chained command after Go edits:
  ```bash
  gofmt -l . && go vet ./... && go test -race ./... && CGO_ENABLED=0 GOOS=windows go build ./... && CGO_ENABLED=0 GOOS=darwin go build ./...
  ```

---

## 4. Session Wrap-Up Checklist

1. **Rewrite `Handoff.md`** (< 65 lines): prune completed chatter, record verified state, and name the exact files/sections the next session should load first.
2. **Capture durable lessons** from web searches or OS/library debugging via `.agents/skills/knowledge-capture/SKILL.md`.
3. **Update `Decisions.md`** (index + ADR) if an architectural choice was added/changed, and **`Roadmap.md`** if slice checkboxes moved.
