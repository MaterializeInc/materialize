---
title: "Architecture Patterns"
description: "Patterns for building with Materialize."
disable_list: true
menu:
  main:
    identifier: "architecture-patterns"
    parent: fundamentals
    name: "Reference architectures"
    weight: 20
aliases:
  - /architecture-patterns/
---

Pattern | Description
--------|------------
[Live business objects for context layers](/fundamentals/architecture-patterns/live-business-objects/) | Turn data siloed across microservices into business objects that Materialize keeps fresh and serves to agents and apps.
[Proactive Agents](/fundamentals/architecture-patterns/proactive-agents/) | Trigger AI agents from live business conditions by sinking exceptions to Kafka.
[Interactive vector search pipelines](/fundamentals/architecture-patterns/search-index/) | Keep a vector or hybrid search index up to date, and re-embed only the documents whose text changed.
[Query offload](/fundamentals/architecture-patterns/query-offload/) | Move expensive, repeated reads off your primary database and serve them from an index in Materialize.
