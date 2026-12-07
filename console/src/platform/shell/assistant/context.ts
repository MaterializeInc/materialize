// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

/**
 * @module
 * Picks the part of the catalog a question is about. The browser's model has
 * a small context window and cannot call tools, so the Shell does the lookups
 * an agent would do and hands the model only the few relations that match.
 */

/** Runs a read-only catalog query and returns its rows as arrays of values. */
export type CatalogReader = (sql: string) => Promise<unknown[][]>;

export interface CatalogObject {
  id: string;
  /** Null for objects in ambient schemas. */
  database: string | null;
  schema: string;
  name: string;
  type: string;
}

export interface SystemEntity {
  /** The ontology's name for the entity, for example `cluster`. */
  name: string;
  /** The relation holding it, as `schema.name`. */
  relation: string;
  description: string;
}

/** How many user objects go into a prompt. */
export const MAX_OBJECTS = 6;
/** How many system catalog relations go into a prompt. */
export const MAX_SYSTEM_ENTITIES = 4;
const MAX_COLUMNS = 24;
const MAX_DESCRIPTION_LENGTH = 140;
/** Past this many objects the ranking only sees the oldest ones. */
const MAX_OBJECTS_READ = 2000;

const STOPWORDS = new Set(
  "the and for from with that this what which who how many much are was were has have had not all any each per show list give get find select where into does can why when than then them their its our you your about over under between".split(
    " ",
  ),
);

/**
 * The words of a question or statement worth matching on, lowercased and
 * roughly singular. Identifiers split on underscores and dots, so
 * `mz_cluster_replicas` and "cluster replica" produce the same words.
 */
export function keywords(text: string): Set<string> {
  const words = text.toLowerCase().match(/[a-z0-9]+/g) ?? [];
  return new Set(
    words
      .filter((word) => word.length >= 3 && !STOPWORDS.has(word))
      .map((word) => (word.endsWith("s") ? word.slice(0, -1) : word)),
  );
}

/**
 * Words users say for things the catalog names differently. Matching is by
 * keyword, so without these a question about freshness finds nothing: the
 * catalog only ever calls it lag.
 *
 * TODO: replace with the ontology's own synonyms once it has them.
 */
const CATALOG_TERMS: Record<string, string[]> = {
  freshnes: ["lag", "wallclock"],
  fresh: ["lag", "wallclock"],
  stale: ["lag", "wallclock"],
  behind: ["lag", "wallclock"],
  delay: ["lag", "wallclock"],
  memory: ["arrangement", "utilization"],
  cpu: ["utilization"],
  slow: ["lag", "hydration"],
  hydrated: ["hydration"],
};

/** A question's keywords, plus the catalog's words for them. */
function catalogKeywords(text: string): Set<string> {
  const words = keywords(text);
  for (const word of [...words]) {
    for (const term of CATALOG_TERMS[word] ?? []) words.add(term);
  }
  return words;
}

const overlap = (words: Set<string>, text: string) => {
  let score = 0;
  for (const word of keywords(text)) {
    if (words.has(word)) score++;
  }
  return score;
};

/**
 * The user objects a text most likely refers to, best match first. When
 * nothing matches, the objects in the session's own schema stand in, so the
 * model still sees real names.
 */
export function rankObjects(
  text: string,
  objects: CatalogObject[],
  session: { database?: string; schema?: string },
): CatalogObject[] {
  const words = keywords(text);
  const scored = objects
    .map((object) => ({
      object,
      // A name match outweighs a schema match.
      score: 2 * overlap(words, object.name) + overlap(words, object.schema),
    }))
    .filter(({ score }) => score > 0)
    .sort((a, b) => b.score - a.score);
  if (scored.length > 0) {
    return scored.slice(0, MAX_OBJECTS).map(({ object }) => object);
  }
  return objects
    .filter(
      (object) =>
        (!session.database || object.database === session.database) &&
        (!session.schema || object.schema === session.schema),
    )
    .slice(0, MAX_OBJECTS);
}

/** The system catalog entities a text mentions, best match first. */
export function rankSystemEntities(
  text: string,
  entities: SystemEntity[],
): SystemEntity[] {
  const words = catalogKeywords(text);
  return entities
    .map((entity) => ({
      entity,
      score:
        3 * overlap(words, entity.name) +
        2 * overlap(words, entity.relation) +
        overlap(words, entity.description),
    }))
    .filter(({ score }) => score > 0)
    .sort((a, b) => b.score - a.score)
    .slice(0, MAX_SYSTEM_ENTITIES)
    .map(({ entity }) => entity);
}

const literal = (value: string) => `'${value.replace(/'/g, "''")}'`;

const quoteIdentifier = (name: string) =>
  /^[a-z_][a-z0-9_]*$/.test(name) ? name : `"${name.replace(/"/g, '""')}"`;

/** An object's name as SQL, qualified so it resolves from any session. */
export const qualifiedName = (object: CatalogObject) =>
  [object.database, object.schema, object.name]
    .filter((part): part is string => part !== null)
    .map(quoteIdentifier)
    .join(".");

export const USER_OBJECTS_QUERY = `SELECT o.id, d.name AS database, s.name AS schema, o.name, o.type
FROM mz_catalog.mz_objects o
JOIN mz_catalog.mz_schemas s ON s.id = o.schema_id
LEFT JOIN mz_catalog.mz_databases d ON d.id = s.database_id
WHERE o.id LIKE 'u%' AND o.type IN ('table', 'source', 'view', 'materialized-view')
ORDER BY o.id
LIMIT ${MAX_OBJECTS_READ}`;

export const SYSTEM_ENTITIES_QUERY =
  "SELECT name, relation, description FROM mz_internal.mz_ontology_entity_types";

const columnsQuery = (ids: string[]) =>
  `SELECT id, name, type FROM mz_catalog.mz_columns WHERE id IN (${ids.map(literal).join(", ")}) ORDER BY id, position`;

const propertiesQuery = (entities: string[]) =>
  `SELECT entity_type, column_name FROM mz_internal.mz_ontology_properties WHERE entity_type IN (${entities.map(literal).join(", ")})`;

const grouped = (rows: unknown[][]) => {
  const groups = new Map<string, unknown[][]>();
  for (const row of rows) {
    const key = String(row[0]);
    groups.set(key, [...(groups.get(key) ?? []), row]);
  }
  return groups;
};

const clip = (text: string) =>
  text.length > MAX_DESCRIPTION_LENGTH
    ? `${text.slice(0, MAX_DESCRIPTION_LENGTH)}...`
    : text;

/**
 * Reads the catalog and describes the relations `text` is about, as the lines
 * that go into a prompt. Empty when nothing in the catalog matches.
 */
export async function buildCatalogContext({
  text,
  session,
  readCatalog,
}: {
  text: string;
  session: { database?: string; schema?: string };
  readCatalog: CatalogReader;
}): Promise<string> {
  const [objectRows, entityRows] = await Promise.all([
    readCatalog(USER_OBJECTS_QUERY),
    // The ontology is newer than the rest of the catalog. Without it the
    // model still gets the user's own objects.
    readCatalog(SYSTEM_ENTITIES_QUERY).catch(() => []),
  ]);
  const objects = rankObjects(
    text,
    objectRows.map(([id, database, schema, name, type]) => ({
      id: String(id),
      database: database === null ? null : String(database),
      schema: String(schema),
      name: String(name),
      type: String(type),
    })),
    session,
  );
  const entities = rankSystemEntities(
    text,
    entityRows.map(([name, relation, description]) => ({
      name: String(name),
      relation: String(relation),
      description: String(description),
    })),
  );

  const [columns, properties] = await Promise.all([
    objects.length > 0
      ? readCatalog(columnsQuery(objects.map((o) => o.id))).then(grouped)
      : new Map<string, unknown[][]>(),
    entities.length > 0
      ? readCatalog(propertiesQuery(entities.map((e) => e.name))).then(grouped)
      : new Map<string, unknown[][]>(),
  ]);

  const lines: string[] = [];
  if (objects.length > 0) {
    lines.push("The user's relations and their columns:");
    for (const object of objects) {
      const described = (columns.get(object.id) ?? [])
        .slice(0, MAX_COLUMNS)
        .map(([, name, type]) => `${quoteIdentifier(String(name))} ${type}`)
        .join(", ");
      lines.push(`- ${qualifiedName(object)} (${object.type}): ${described}`);
    }
  }
  if (entities.length > 0) {
    lines.push("System catalog relations and their columns:");
    for (const entity of entities) {
      const described = (properties.get(entity.name) ?? [])
        .slice(0, MAX_COLUMNS)
        .map(([, name]) => String(name))
        .join(", ");
      lines.push(
        `- ${entity.relation}: ${described}. ${clip(entity.description)}`,
      );
    }
  }
  return lines.join("\n");
}
