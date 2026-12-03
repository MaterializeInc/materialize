# Agent Skills for Materialize

This directory contains skills that teach coding agents how to work effectively
in the Materialize codebase. The canonical path is `.agents/skills/`;
`.claude/skills` is a compatibility symlink for Claude Code. Skills are
triggered automatically based on their `SKILL.md` metadata, or can be invoked
explicitly with `$<skill-name>` in Codex and `/<skill-name>` in Claude Code.

> **Note:** This README is for humans browsing the repo. Agent runtimes do not
> read this file when deciding which skills to trigger; they use the `name` and
> `description` fields in each skill's `SKILL.md` frontmatter.

## Development Workflow

| Skill | When to use | What it does |
|---|---|---|
| **mz-run** | Compiling, running locally, formatting, linting | Build and run Materialize locally (`cargo check`, `bin/environmentd`, `bin/fmt`, `bin/lint`, log filters, jemalloc) |
| **mz-test** | Running or writing tests, choosing a test framework | General testing guide: unit tests, sqllogictest, testdrive, pgtest, mzcompose, reproducing bugs. Points to dedicated skills for specific frameworks |
| **mz-commit** | Committing, creating PRs, pushing | Pre-push checklist, PR title conventions, Cargo.lock discipline, git workflows |
| **mz-pr-review** | Reviewing code changes | Local code review against Materialize standards for tests, style, error messages, architecture, and polish |
| **mz-debug-ci** | CI failures, red builds, Buildkite issues | Investigates Buildkite failures using `gh` and `bk` CLI tools to identify root causes, and reviews main, release failures and flakes in the CI ledger |
| **mz-dbt-release** | Cutting a new `dbt-materialize` PyPI release | Bumps the version in `__version__.py` + `setup.py`, dates the `Unreleased` CHANGELOG entry, opens the release PR |
| **mz-release-signoff** | Verifying a release candidate on the Grafana dashboards | Compares metrics across the release boundary per area and region. Metric references with measured baselines for compute, adapter, sources and sinks, persist, and the release-health and networking dashboards |
| **mz-dependencies** | Adding, updating, or removing Rust dependencies | Workspace dependency rules, Cargo.lock discipline, license policy sync between `deny.toml` and `about.toml` |
| **mz-feature-flags** | Adding a feature flag or dyncfg, or reviewing one | Production default policy, enabling flags in CI, `bin/lint-test-flags`, LaunchDarkly caveats |
| **mz-llm-checks** | Running the LLM checks on a change, adding or tuning a check | Runs `bin/llm-check`, and points to the authoring guide in `.agents/checks/README.md` |

## Performance

| Skill | When to use | What it does |
|---|---|---|
| **mz-benchmark** | Adding or debugging benchmark scenarios | Three measurement frameworks: Feature Benchmark (micro-benchmarks), Scalability Test (throughput under concurrency), Parallel Benchmark (sustained latency) |
| **mz-profile** | Something is slow or using too much memory | CPU profiling with samply, memory profiling with heaptrack, binary size analysis |
| **mz-query-tracing** | Understanding where time goes in SQL execution | Distributed tracing with OpenTelemetry/Tempo to get a latency breakdown of any SQL statement |
| **mz-console-scalability** | Measuring what Console load costs `mz_catalog_server` | Runs the Console scalability suite against a replayed captured workload and reports catalog_server CPU per phase and per viewer |

## Specialized Test Frameworks

These skills provide deep guidance for specific test frameworks. For help
choosing which framework to use, start with **mz-test**.

| Skill | When to use | What it does |
|---|---|---|
| **mz-platform-checks** | Testing feature survival across restarts/upgrades | Write Check classes with initialize/manipulate/validate phases that run across upgrade and restart scenarios |
| **mz-parallel-workload** | Testing for panics under concurrent SQL | Extend the stress-testing framework that runs random SQL actions concurrently to catch panics and unexpected errors |
| **mz-limits-test** | Stress-testing with large numbers of objects | Add Generator subclasses that scale tables, views, sources, etc. to catch panics, stack overflows, and OOMs |

## Architecture

| Skill | When to use | What it does |
|---|---|---|
| **mz-adapter-guide** | Working on or asking about the adapter layer | Correctness invariants and architectural notes for the coordinator, pgwire, peek paths, timestamp oracle, and related crates |

## Console

| Skill | When to use | What it does |
|---|---|---|
| **mz-console-review** | Reviewing a PR or diff under `console/` | Checklist of what Console reviewers actually flag (distilled from ~570 review comments), plus running the change to verify claims and posting findings as one GitHub review |
| **mz-renovate-triage** | Triaging Renovate dependency PRs, by hand or on a schedule | Sorts open Renovate PRs by risk, checks what CI can't (breaking changes that touch our code, silently ignored config, dev scripts, Node and browser support), and posts one verdict comment per PR for the approver. `lessons.md` records what past Console upgrades needed |
| **mz-query-perf** | A Console/catalog SQL query is slow | Diagnoses the plan on real `mz_catalog` / `mz_internal` relations, then measures candidate rewrites with a synthetic-fleet sweep |
