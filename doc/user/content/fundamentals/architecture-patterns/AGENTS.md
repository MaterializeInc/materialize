# Building reference architectures

Each page in this directory is a reference architecture: a pattern page in the
docs plus a runnable example in the
[materialize-reference-architectures](https://github.com/MaterializeInc/materialize-reference-architectures)
repository. Build and change both together. `query-offload.md` and
`live-business-objects.md` are the reference pages. Hugo skips this file
(`ignoreFiles` in `doc/user/config.toml`), so it never publishes.

## The page

Copy the structure of `live-business-objects.md`:

1. Intro, three short paragraphs: the problem in the reader's terms, what the
   pattern does and how Materialize does it, and the example the page uses.
1. `## Get started` with two tabs, in this order: **Agent prompt**, then
   **Reference repo**. See "The agent prompt" and "The reference repo" below.
1. `## When to use this pattern`: three bullets.
1. `## Architecture`: the diagram, then a numbered list with one step per
   stage in the diagram.
1. One `##` section per step, each with the SQL for that step.
1. `## Consistency`, `## Production considerations`, `## Learn more`.

Name the page after the pattern, matching the use case name in
`canon/terminology.md` in the
[product-marketing](https://github.com/MaterializeInc/product-marketing)
repository (also served by the `product-marketing:materialize-product-marketing`
skill). If you can't read it, ask the user for the name. Add a row to
`_index.md`. When
you rename a page, add the old URL to `aliases`.

Every SQL block must run against the Materialize Emulator and match the
reference repo's `materialize/setup.sql`, apart from hosts and passwords. Show
`EXPLAIN` or query output only when you copied it from the Emulator. State
numbers measured in the reference repo with their conditions ("on the
Emulator", "with Postgres limited to 2 CPUs").

## The agent prompt

The prompt points a coding agent at the page's own Markdown rendition, so the
page is the instructions. Write the page so an agent can follow it top to
bottom against the reader's systems: every step has its SQL, and placeholders
look like `'<host>'`.

Put the copy prompt box first in the **Agent prompt** tab:

```
{{< agent-setup-prompt self="true" task="<Imperative sentence: what to build.>" then="<The first question the agent asks the user.>" >}}
```

- `task` names the outcome, for example "Offload read queries from my primary
  database to Materialize."
- `then` asks for the one input the agent needs before it starts, for example
  which database and which queries.
- Don't put steps in the prompt. Change the page instead.

The reference repo README ends with the same prompt under `## Adapt it`, as
plain text, with the URL
`https://materialize.com/docs/markdown-docs/fundamentals/architecture-patterns/<slug>/index.md`.
Keep the two prompts identical.

## The diagram

Hand-write an SVG at `doc/user/static/images/<slug>_architecture.svg`, in the
style of `query_offload_architecture.svg`:

- `viewBox` 1280 wide, background `#14121f`.
- Systems (services, Materialize, consumers): `#1c1a29` fill, `#6d4fd8`
  stroke, uppercase monospace label.
- Clusters: dashed `#6d4fd8` outline with a sans-serif label.
- Tables and other objects: `#2a2739` fill, `#8b86a3` stroke, monospace name.
- What the pattern is about (the indexed objects): `#3a2350` fill, `#d14be0`
  stroke.
- Arrows: `#c9c4dc`, dashed for CDC. The read path agents and apps use is
  `#d14be0`.
- Text: `#f2f0fa` for names, `#c9c4dc` and `#a8a4b8` for annotations.
- Use the object names from the page's SQL, not generic labels.
- The `<title>` and the Markdown alt text are the same sentence, and describe
  the flow from left to right.

Render it with Playwright and look at it before you commit: no text over lines
or borders, no clipped labels.

## The reference repo

Add one top-level directory per pattern, named after the page slug. It must:

- Start with `docker compose up --build` and need nothing but Docker. Use the
  `materialize/materialized:latest` Emulator image.
- Have a `README.md` with these sections: intro with a link to the docs page,
  `## Run it`, `## Try it`, `## How it works` (a text diagram and a table of
  paths), `## Adapt it` (the agent prompt), `## Clean up`. Include a
  `ui-screenshot.png` of the dashboard, if there is one.
- Have a `CLAUDE.md` with commands, the architecture across files, and
  conventions, like the existing directories.
- Carry the Materialize BSL copyright header on every source file.

Add a row to the root `README.md` table and a bullet to the root `CLAUDE.md`.

Run the stack from a clean state (`docker compose down -v`, then
`docker compose up --build`), try every action the README lists, and run the
setup a second time to check it is idempotent.

## Pull requests

One change, two PRs: one in `MaterializeInc/materialize` for the page, one in
`MaterializeInc/materialize-reference-architectures` for the code.

1. Push both branches and open both PRs. Open the docs PR as a draft
   (`CLAUDE.md` at the repository root).
1. Edit each PR body to link the other: write
   `MaterializeInc/materialize-reference-architectures#<n>` in the docs PR and
   `MaterializeInc/materialize#<n>` in the reference repo PR, so GitHub
   cross-links them. Put the Linear ticket in both.
1. The docs PR body links the preview page,
   `https://preview.materialize.com/materialize/<n>/fundamentals/architecture-patterns/<slug>/`.
1. Merge the reference repo PR first, so the page's clone instructions work
   when it publishes.
