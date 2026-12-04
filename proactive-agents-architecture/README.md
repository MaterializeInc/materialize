# Proactive agents with Materialize

A reference architecture for agents that start work on their own when
something in the business needs attention. A logistics company uses
Materialize to detect shipment exceptions, sink them to Kafka, and trigger an
agent that fixes them.

Read the full walkthrough in the docs:
[Proactive agents](https://materialize.com/docs/fundamentals/architecture-patterns/proactive-agents/).

## Run it

Requires Docker.

```bash
docker compose up --build
```

Open the dashboard at <http://localhost:8080>. Within a minute you see
shipments in transit, exceptions opening, and the agent acting on them.

![The dashboard: shipments in transit, open exceptions, and the actions the agent took](ui-screenshot.png)

To have Claude make decisions instead of fixed rules, set an API key first:

```bash
export ANTHROPIC_API_KEY=<your-key>
docker compose up --build
```

## Try it

- **Inject an exception.** Use the buttons to delay a shipment, break the cold
  chain, or take a tracker offline. Offline trackers raise a `missed_scan`
  exception after 90 seconds.
- **Pause the agent.** Exceptions pile up in the dashboard. Resume the agent and
  watch it drain the backlog.
- **Watch the agent.** `docker compose logs -f agent` shows each action and the
  tombstone that confirms the exception cleared.
- **Query Materialize.** `psql postgres://materialize@localhost:6875/materialize`,
  then `SELECT * FROM shipment_exceptions;`. The Materialize Console is at
  <http://localhost:6874>.

## How it works

```
Postgres ──CDC──► Materialize ──sink──► Kafka ──► agent ──write──► Postgres
                       ▲                            │
                       └── read context AS OF AT LEAST <materialize-timestamp>
```

| Path | What it does |
| --- | --- |
| `postgres/init.sql` | The system of record: customers, carriers, shipments, and agent actions. |
| `materialize/setup.sql` | Ingests Postgres, models `shipment_context`, defines `shipment_exceptions`, and sinks it to Kafka. |
| `app/agent.py` | Consumes exceptions, reads context as of the event's timestamp, decides, and writes the fix to Postgres. |
| `app/simulator.py` | Creates shipments, records scans, and injects exceptions. |
| `app/ui.py`, `app/static/index.html` | The dashboard. Reads from Materialize and writes to Postgres. |

## Adapt it

Copy this prompt into your coding agent to build the pattern for your own
systems:

```text
Build a proactive agent on Materialize. Fetch
https://materialize.com/docs/markdown-docs/fundamentals/architecture-patterns/proactive-agents/index.md
and follow it. Start by asking me which source systems I use and which
business exceptions the agent should respond to.
```

## Clean up

```bash
docker compose down -v
```
