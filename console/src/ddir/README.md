# DDIR Console spike

DDIR owns application state and generates HTML by default. Model a new view as a
program over Materialize updates, browser events, routes and preferences. Give
each new use of React a specific reason and describe what would let us remove it.
An existing React component elsewhere in the Console is not sufficient reason.

## Rendering a view

Follow the [spreadsheet example](https://github.com/TimelyDataflow/differential-dataflow/tree/59d36012da39e766784fe46dbcc34739ab9b8074/interactive/tutorial/page/playground/projects/sheet).
Start with [breadcrumbs.ddp](breadcrumbs.ddp) for a small view or
[explorer.ddp](explorer.ddp) for recursive state and event handling.

1. Encode external strings as UTF-8 with `bytes`. Give each entity stable integer
   IDs for its nodes. Reserve zero for the root. Pass data to `DomView.update`
   as named sets. An omitted set is unchanged, an empty set retracts its rows.
   Include a sequence number on repeated clicks.
2. Derive visible data, interaction state and the `html` collection in DDIR.
   [html.ddp](html.ddp) defines the shared vocabulary. A node carries its parent,
   sibling order and tag. Attributes, labels, numeric text and positions can
   change independently. Emit separate integer outputs for browser effects.
3. [dom.ts](dom.ts) applies signed changes directly to keyed elements. It uses
   text nodes and restricts tags, attributes and URLs. Links can navigate to
   local routes or the configured support URL. The host maps width and color to
   individual CSS properties. Avoid arbitrary markup, style strings and event
   handler attributes.
4. Test insertion, retraction, focus and stable identity with the real WASM
   module. Verify that a change made in another SQL session appears without a
   refresh. Check the socket and HTTP trace for unintended polling.

## Current boundaries

| Area            | DDIR owns                                                  | Why a host remains and when it can go                                                                                                         |
| --------------- | ---------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------- |
| Object Explorer | Tree, expansion, search, type filters, selection and DOM   | React connects the catalog and router. Remove it when the route can mount the program directly.                                               |
| Clusters        | Replica rankings, hydration, memory chart and object list  | Existing pages supply metric snapshots and formatted units. Retire the wrappers as the remaining tables consume shared relations.             |
| Workflow        | Reachability, highlights, node status, placement and cards | The camera and SVG edges share a Dagre layout. Replace the React layer when the host can draw the edges and handle pan and zoom.              |
| SQL results     | Filter, order, pages, follow state, toolbar and table      | The shell supplies formatted cells and owns the editor, downloads and clipboard. Move the mount when shell events can feed the view directly. |
| Notifications   | License notice visibility, expiry and dismissal            | The layout supplies the clock, permissions and stored dismissal. Remove the wrapper when these are common inputs.                             |
| Navigation      | Breadcrumbs and current-page marking                       | The router supplies paths and actions. Migrate the remaining controls as route state becomes a shared input.                                  |

## Live reads

Use `live: true` for eligible single Console reads in `executeSqlV2`. Where a
session expression prevents subscription, a separate projection can expose
keys for a local join, as in [ownership.ddp](ownership.ddp). Keep writes and
user SQL explicit. Use `pollUnlessLive` for timers needed on HTTP fallback.

[live.ts](live.ts) shares identical statements, parameters and session settings
within an authenticated environment. Progress messages seal batches. A worker
applies signed row weights in [bag.ddp](bag.ddp). TanStack Query still provides
observers and typed snapshots for existing screens. Unsupported reads fall
back to HTTP. Switching sessions disposes of the feeds.

The worker still publishes full snapshots to adapters. View programs run on
the main thread and some adapters re-encode all rows. SQL result sorting uses
formatted text. Measure large catalogs and sustained streams before treating
this path as production ready.

## Local development

Install the Rust target with `rustup target add wasm32-unknown-unknown` and run
`yarn install --immutable` from `console/`. The start, test and build scripts
invoke `bin/build-ddir`. It fetches the pinned revision and builds the tutorial
WASM with an isolated dependency lock. The first build needs network access.

```sh
CONSOLE_DEPLOYMENT_MODE=flexible-deployment DEV_SERVER_PROXY_PORT=6876 yarn start
yarn test run src/ddir
yarn ddir:inventory --json
```

The inventory counts static call sites. Use a browser trace to establish which
queries actually stream in a particular deployment.
