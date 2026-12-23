---
name: knowledge-capture
description: >-
  Use this skill after web searches, external documentation lookups, or
  non-trivial debugging sessions to distill reusable lessons into .agents/skills/
  or .agents/rules/ for fast, low-token future handoffs.
---

# Knowledge Capture Procedure

Follow this workflow whenever you uncover non-obvious facts (e.g., Windows SCM/`systemd`/`launchd` quirks, `franz-go`/gRPC/OTel nuances, or verified web-search findings) that future sessions will need.

## 1. Choose the Right Destination
- **Library recipe, OS quirk, or research summary** → `.agents/skills/<topic>/SKILL.md` *(preferred — progressive disclosure, near-zero idle token cost)*.
- **File/package-scoped coding constraint** → `.agents/rules/<topic>.md` with `trigger: glob` *(zero cost outside matching files)*.
- **Architectural trade-off / rationale** → `Decisions.md` (index + ADR entry).
- **Transient session state** → `Handoff.md` only.

## 2. Authoring a Topic Skill (`.agents/skills/<topic>/SKILL.md`)
1. Use a lowercase hyphenated folder name (e.g., `.agents/skills/windows-scm-notes/`).
2. Required YAML frontmatter:
   ```yaml
   ---
   name: <topic>
   description: >-
     State clearly what this covers and when an agent should load it.
   ---
   ```
3. Keep `SKILL.md` < 100 lines:
   - **Verified Context:** Go/library version, date (`YYYY-MM-DD`), source URL(s).
   - **Key Gotchas:** Concrete constraints and failure modes.
   - **Minimal Pattern:** Short working snippet or verification command.
4. Place bulky reference payloads in `.agents/skills/<topic>/references/` and link them relatively.

## 3. Authoring a Scoped Rule (`.agents/rules/<topic>.md`)
Every rule file **must** begin with a `trigger` frontmatter block or it will not load:
- File-scoped (`glob` — preferred for code rules; comma-separated string prefixed with `**/`):
  ```yaml
  ---
  trigger: glob
  globs: "**/osservice/**/*.go, **/*_windows.go"
  ---
  ```
- On-demand (`model_decision`):
  ```yaml
  ---
  trigger: model_decision
  description: When to activate this rule.
  ---
  ```
- Universal (`always_on` — avoid unless truly global and < 30 lines).

## 4. Cleanup Check
- Edit existing skills/rules in place instead of creating overlapping files.
- Mention new/updated `.agents/` files in `Handoff.md`.
