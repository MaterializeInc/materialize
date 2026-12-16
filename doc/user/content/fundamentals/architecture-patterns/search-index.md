---
title: "Interactive vector search pipelines"
description: "Keep a vector or hybrid search index up to date: define the search document in SQL, sink its changes to Kafka, and re-embed only the documents whose text changed."
menu:
  main:
    parent: architecture-patterns
    name: "Interactive vector search pipelines"
    weight: 15
    identifier: 'architecture-patterns-search-index'
---

Agents and apps find what they need through a search index, such as
OpenSearch, Elasticsearch, or turbopuffer. Each search document pulls data from
many tables, often owned by different services. Most teams keep the index
fresh by rebuilding it on a schedule, which leaves it minutes to hours behind,
or with a custom pipeline that has to work out which documents each upstream
change affects.

With Materialize, you define the search document as a materialized view.
Materialize keeps it up to date as your source systems change and pushes only
the documents that changed to the index, through a
[Kafka sink](/sql/create-sink/kafka/). An embedding transform recomputes a
vector only when the text it was computed from changed, so embedding costs
follow real changes, not the rebuild schedule.

This page walks through the pattern using an online store that serves hybrid
(keyword and vector) product search from OpenSearch.

## Get started

{{< tabs >}}
{{< tab "Agent prompt" >}}

Copy this prompt into your coding agent.

{{< agent-setup-prompt self="true" task="Keep a search index up to date with Materialize." then="Start by asking me which source systems I use, which search index I use, and what a search document should contain." >}}

{{< /tab >}}
{{< tab "Reference repo" >}}

Run the complete example locally with Docker. It lives in the `search-index`
directory of the
[Materialize reference architectures](https://github.com/MaterializeInc/materialize-reference-architectures)
repository, and includes Postgres, Kafka, the Materialize Emulator, Kafka
Connect, OpenSearch, a local embedding model, a store simulator, and a search
page at `http://localhost:8080`.

```bash
git clone https://github.com/MaterializeInc/materialize-reference-architectures
cd materialize-reference-architectures/search-index
docker compose up --build
```

{{< /tab >}}
{{< /tabs >}}

## Architecture

![Interactive vector search pipeline architecture: Postgres tables flow through CDC into Materialize, which maintains the search document as a materialized view. A Kafka sink pushes each change to a topic. Kafka Connect embeds only the changed text with perfect-embedding and upserts the document into OpenSearch. Apps and agents run hybrid searches against OpenSearch.](/images/search_index_architecture.svg)

1. Materialize ingests your operational data with change data capture.
1. A materialized view defines the search document: one row per document,
   joined across every table it needs.
1. A Kafka sink emits each change to the view, with the document's old and new
   values.
1. In Kafka Connect, [`perfect-embedding`](https://github.com/MaterializeInc/perfect-embedding)
   embeds the text columns whose values changed, and the OpenSearch connector
   upserts the document or deletes it.
1. Apps and agents search the index. An agent that changes a product finds the
   change when it searches again, without waiting for a rebuild.

## Ingest operational data

Connect Materialize to the system of record. This example uses a
[PostgreSQL source](/ingest-data/postgres/). Product content, prices, stock,
and reviews live in separate tables:

```mzsql
CREATE SECRET pg_password AS '<password>';

CREATE CONNECTION pg_conn TO POSTGRES (
    HOST 'postgres', PORT 5432, USER 'postgres',
    PASSWORD SECRET pg_password, DATABASE 'store'
);

CREATE SOURCE store FROM POSTGRES CONNECTION pg_conn (PUBLICATION 'mz_source');

CREATE TABLE brands     FROM SOURCE store (REFERENCE public.brands);
CREATE TABLE categories FROM SOURCE store (REFERENCE public.categories);
CREATE TABLE products   FROM SOURCE store (REFERENCE public.products);
CREATE TABLE prices     FROM SOURCE store (REFERENCE public.prices);
CREATE TABLE inventory  FROM SOURCE store (REFERENCE public.inventory);
CREATE TABLE reviews    FROM SOURCE store (REFERENCE public.reviews);
```

## Define the search document

The search document is a materialized view with one row per product. It holds
two kinds of columns:

- `content` is the text to embed. It joins the product's name, brand, and
  category with its description.
- The rest are attributes for filtering and ranking, such as price, stock, and
  rating. They change often and never need a new embedding.

```mzsql
CREATE MATERIALIZED VIEW product_search AS
WITH stock AS (
    SELECT product_id, sum(units)::int AS units
    FROM inventory
    GROUP BY product_id
),
ratings AS (
    SELECT product_id,
           round(avg(rating), 2)::float8 AS rating,
           count(*)::int AS review_count
    FROM reviews
    GROUP BY product_id
)
SELECT p.product_id,
       p.name,
       b.name AS brand,
       c.name AS category,
       p.name || '. ' || b.name || ' ' || c.name || '. ' || p.description AS content,
       pr.price::float8 AS price,
       coalesce(s.units, 0) AS units,
       coalesce(s.units, 0) > 0 AS in_stock,
       coalesce(r.rating, 0) AS rating,
       coalesce(r.review_count, 0) AS review_count
FROM products p
JOIN brands b USING (brand_id)
JOIN categories c USING (category_id)
JOIN prices pr USING (product_id)
LEFT JOIN stock s USING (product_id)
LEFT JOIN ratings r USING (product_id);
```

Materialize works out which documents each upstream change affects. Renaming
a brand updates the `content` of every product of that brand, and only those
products. A new review updates one product's `rating`. You don't write that
mapping.

## Sink changes to Kafka

```mzsql
CREATE CONNECTION kafka_conn TO KAFKA (BROKER '<broker>');

CREATE CONNECTION csr_conn TO CONFLUENT SCHEMA REGISTRY (URL '<schema-registry-url>');

CREATE SINK product_search_sink
    FROM product_search
    INTO KAFKA CONNECTION kafka_conn (TOPIC 'product_search_v1')
    KEY (product_id) NOT ENFORCED
    FORMAT AVRO USING CONFLUENT SCHEMA REGISTRY CONNECTION csr_conn
    ENVELOPE DEBEZIUM;
```

`ENVELOPE DEBEZIUM` wraps each change in a `before` and `after` value. The
embedding transform compares the two to find the columns that changed. The key
is the document ID, so all changes to one document land in one partition, in
order.

For example, when a sale lowers a product's stock from 77 to 74 units, the
sink writes this record, decoded from Avro. Only `units` differs between
`before` and `after`, so the transform does not re-embed `content`:

```json
// Key
{"product_id": 18}

// Value
{
  "before": {"row": {
    "product_id": 18, "name": "Moss linen duvet cover",
    "brand": "Fernway", "category": "Home",
    "content": "Moss linen duvet cover. Fernway Home. Stonewashed linen duvet cover that stays cool in summer and gets softer with every wash.",
    "price": 36.35, "units": 77, "in_stock": true,
    "rating": 4.6, "review_count": 5
  }},
  "after": {"row": {
    "product_id": 18, "name": "Moss linen duvet cover",
    "brand": "Fernway", "category": "Home",
    "content": "Moss linen duvet cover. Fernway Home. Stonewashed linen duvet cover that stays cool in summer and gets softer with every wash.",
    "price": 36.35, "units": 74, "in_stock": true,
    "rating": 4.6, "review_count": 5
  }}
}
```

A new document has a `before` of `null`, and a deleted one has an `after` of
`null`.

## Create the index

The connector does not create a vector mapping, so create the index before
the connector writes to it. Declare the vector field with the dimensions of
your embedding model:

```nofmt
PUT /product_search_v1
{
  "settings": { "index.knn": true },
  "mappings": {
    "properties": {
      "product_id": { "type": "integer" },
      "name":       { "type": "text" },
      "content":    { "type": "text" },
      "price":      { "type": "double" },
      "in_stock":   { "type": "boolean" },
      "rating":     { "type": "double" },
      "content_embedding": {
        "type": "knn_vector",
        "dimension": 384,
        "method": { "name": "hnsw", "engine": "lucene", "space_type": "cosinesimil" }
      }
    }
  }
}
```

Add a read alias, `products`, and send queries to the alias. To rebuild the
index later, you point the alias at a new index instead of changing every
client.

For hybrid search, create a search pipeline that normalizes and blends the
keyword and vector scores:

```nofmt
PUT /_search/pipeline/hybrid
{
  "phase_results_processors": [{
    "normalization-processor": {
      "normalization": { "technique": "min_max" },
      "combination": {
        "technique": "arithmetic_mean",
        "parameters": { "weights": [0.3, 0.7] }
      }
    }
  }]
}
```

## Embed only what changed

Run the [OpenSearch connector](/export-data/opensearch/) in Kafka Connect with
`perfect-embedding` as a transform. For each change, the transform recomputes
the embedding of a column in `embedded.columns` only if its value changed, and
leaves the rest of the document alone:

```json
{
  "name": "opensearch-product-search",
  "config": {
    "connector.class": "io.aiven.kafka.connect.opensearch.OpenSearchSinkConnector",
    "topics": "product_search_v1",
    "connection.url": "http://opensearch:9200",
    "key.ignore": "false",
    "schema.ignore": "true",
    "index.write.method": "upsert",
    "behavior.on.null.values": "delete",
    "max.in.flight.requests": "1",
    "consumer.override.isolation.level": "read_committed",
    "key.converter": "io.confluent.connect.avro.AvroConverter",
    "key.converter.schema.registry.url": "<schema-registry-url>",
    "value.converter": "io.confluent.connect.avro.AvroConverter",
    "value.converter.schema.registry.url": "<schema-registry-url>",
    "transforms": "extractKey,embed",
    "transforms.extractKey.type": "org.apache.kafka.connect.transforms.ExtractField$Key",
    "transforms.extractKey.field": "product_id",
    "transforms.embed.type": "com.materialize.connect.smt.embedding.EmbeddingDiffTransform",
    "transforms.embed.embedded.columns": "content",
    "transforms.embed.provider": "openai",
    "transforms.embed.openai.api.key": "<api-key>",
    "transforms.embed.openai.model": "text-embedding-3-small",
    "transforms.embed.openai.dimensions": "384"
  }
}
```

- `index.write.method` must be `upsert`. The transform omits the embedding of
  an unchanged column, and an upsert keeps the stored one.
- `behavior.on.null.values` set to `delete` turns a deleted row into a
  document delete.
- `transforms.embed.openai.endpoint` points the transform at any service that
  implements the OpenAI embeddings API. The reference repo uses it to run a
  local model.

In the reference repo, a simulator changes prices, stock, and reviews several
times a second. Each of those changes reaches the index, and none of them
costs an embedding. Editing a description re-embeds one product. Renaming a
brand re-embeds that brand's products.

To push to turbopuffer instead, see [turbopuffer](/export-data/turbopuffer/).
For Elasticsearch, see [Elasticsearch](/export-data/elasticsearch/).

## Search the index

A hybrid query runs a keyword query and a vector query and blends their
scores. Embed the query text with the same model as the documents, and filter
on the live attributes:

```nofmt
POST /products/_search?search_pipeline=hybrid
{
  "query": {
    "hybrid": {
      "queries": [
        { "bool": {
            "must":   [{ "multi_match": { "query": "gear for a cold night outdoors",
                                          "fields": ["name^2", "content"] } }],
            "filter": [{ "term": { "in_stock": true } }] } },
        { "knn": { "content_embedding": {
            "vector": [ ... ], "k": 10,
            "filter": { "term": { "in_stock": true } } } } }
      ]
    }
  }
}
```

A product that sells out drops out of filtered results without a new
embedding. In the reference repo, edits became searchable 0.4 to 1.1 seconds
after the write to Postgres, end to end.

## Production considerations

- **Search indexes are not transactional.** The connector writes documents in
  batches. An upstream transaction that changes many documents becomes visible
  in search over several batches. When an agent needs the exact state of a
  record, have it read the view from Materialize after the search.
- **Delivery is at least once.** Keep `max.in.flight.requests` at `1`, key the
  topic by document ID, and use upserts, so that replays converge on the
  latest version of each document.
- **Plan for embedding failures.** The transform retries transient errors.
  Route records that still fail to a dead letter queue with
  `errors.deadletterqueue.topic.name`, and monitor it.
- **Size the sink cluster for the snapshot.** A new sink loads the whole view
  when it starts. See [Kafka sink](/sql/create-sink/kafka/).

## Learn more

- [OpenSearch](/export-data/opensearch/),
  [Elasticsearch](/export-data/elasticsearch/), and
  [turbopuffer](/export-data/turbopuffer/): step-by-step guides for each
  index.
- [Live business objects](/fundamentals/architecture-patterns/live-business-objects/):
  model the business objects behind your search documents.
- [`CREATE SINK`: Kafka](/sql/create-sink/kafka/): sink options and envelopes.
- [`perfect-embedding`](https://github.com/MaterializeInc/perfect-embedding):
  transform options, metrics, and custom embedding providers.
