# LLM checks

An LLM check is a review rule, written in prose and judged by a model. Add one
when you are about to write the same review comment again and no lint or test
can enforce the rule. For now the checks run locally, before you ask for review.

## Running the checks

```
bin/llm-check run
```

This judges your working tree against where it branched off `main`, together
with the description of its pull request, or with its commit messages while it
has none. Every check whose `paths` match a changed file gets a model run of
its own and prints `pass`, `fail` with its findings, or `error` if the judge
gave no clear verdict. In Claude Code and Codex, ask to "run the LLM checks".

A finding is a claim by a model, and you decide whether it is right. If it is
wrong, add your change to the check as a green example and tune the rule.

## Adding a check

Create `.agents/checks/<name>/CHECK.md`:

```markdown
---
paths: ["src/**/*.rs"]
model: sonnet
effort: low
examples:
  send_inside_assert:
    expect: red
    base: 8327b66ed694407f03c272110d36ed3716d42fb3
    finding: src/compute/src/compute_state.rs
  soft_assert_conversion:
    expect: green
    commit: f0cdedca04109ca38ea8fab710bf680e4e00c48b
---

What must hold and why, what to look at in a change, and what looks similar
but is not a violation.
```

The model knows nothing about your subsystem. The text below the frontmatter is
all it gets.

| Field | Meaning |
|---|---|
| `paths` | Globs for the files the check is about, every file if unset. The check runs on a change that touches one of them, and the judge gets the diff of these files only. `*` stays within a directory, `**` crosses them. |
| `model`, `effort` | The Claude model that judges the check, `sonnet` if unset, and its reasoning effort. |
| `examples` | Changes the check must flag, `expect: red`, and changes it must pass, `expect: green`. |

An example is one of:

- `commit`: a commit on `main`. Its diff is the change and its message is the
  description.
- `base`: the commit that `<example>.patch`, next to `CHECK.md`, applies to.
  This is for a change that never landed, such as a PR before review. Create
  the patch with `git diff <base> > .agents/checks/<name>/<example>.patch`.

A red example can name the file at fault as `finding`. The check then has to
report that file, so that a failure for an unrelated reason does not count as
a catch.

```
bin/llm-check eval <name>
```

This replays every example three times, each in a checkout of its own commit,
and prints how many runs gave the expected verdict. A model answers the same
question differently from run to run, so tune the rule until every run is
right. Start with the cheapest `model` and `effort` and raise them only if the
examples need it. An example that touches no file in the check's `paths` counts
as wrong, because `run` would skip the check on it.

## Judges

| Flag | Judge | Model |
|---|---|---|
| none | `claude` | The check's `model` and `effort` |
| `--codex` | `codex` | The CLI's default |
| `--openrouter` | `opencode` with its OpenRouter login | `deepseek/deepseek-v4.1-flash-1017` |

`--model` and `--effort` override the model and the effort for every check.
`opencode` takes no effort.

A judge gets the diff of the check's `paths` and can read the checkout. It
cannot change a file. A diff too large for the model ends in `error`, so keep
`paths` narrow.
