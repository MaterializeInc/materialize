---
name: mz-llm-checks
description: >
  Run the repository's LLM checks (rules in .agents/checks) on the current
  change, or add and tune a check. Trigger: "run the LLM checks", "llm-check",
  "add an LLM check", "this check is a false positive", or edits under
  .agents/checks/.
---

# LLM checks

Run `bin/llm-check run`, with `--codex` if you are Codex. It judges the working
tree against every check in `.agents/checks` that applies, each in a fresh
model run, and takes a few minutes. Read the code behind each finding and
report whether you agree with it. Do not fix a violation unless asked.

To add or tune a check, follow `.agents/checks/README.md`. A change to a rule
is done when `bin/llm-check eval <check>` passes.
