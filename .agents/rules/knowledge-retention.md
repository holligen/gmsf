---
trigger: model_decision
description: Guidelines for persisting durable web-search findings, library quirks, and repo invariants into .agents/skills/ or .agents/rules/ without bloating always-on token budgets.
---

# Knowledge Retention Guidelines

Prevent repeated web searches and debugging cycles while protecting turn-by-turn token budgets:

1. **Check before searching:** Scan available `.agents/skills/` descriptions before running web searches or external doc lookups.
2. **Default to Skills (`.agents/skills/<topic>/SKILL.md`):** Use skills for library recipes, OS-specific nuances (e.g., Windows SCM, `systemd`, `launchd`), and distilled research. Skills load on demand via progressive disclosure (near-zero idle cost).
3. **Scope Rules Tightly (`.agents/rules/<topic>.md`):** Always include valid frontmatter (`trigger: glob` with `globs: "**/pkg/**/*.go"` or `trigger: model_decision` with `description:`). Reserve `trigger: always_on` strictly for universal invariants under 30 lines.
4. **Distill & Date:** Store only verified facts, versions, source URLs, date (`YYYY-MM-DD`), and minimal working patterns. Update or delete stale entries in place rather than duplicating.
