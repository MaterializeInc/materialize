// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

export const OBJECT_TYPE_TO_LABEL = {
  connection: "Connections",
  index: "Indexes",
  "materialized-view": "Materialized Views",
  secret: "Secrets",
  sink: "Sinks",
  source: "Sources",
  table: "Tables",
  view: "Views",
} as const;

export type SupportedObjectType = keyof typeof OBJECT_TYPE_TO_LABEL;

export const SUPPORTED_OBJECT_TYPES = Object.keys(
  OBJECT_TYPE_TO_LABEL,
) as SupportedObjectType[];

export const SUPPORTED_SYSTEM_OBJECT_TYPES = [
  "index",
  "source",
  "table",
  "view",
] as SupportedObjectType[];

export type ObjectExplorerNodeType =
  | "database"
  | "schema"
  | "objectType"
  | "schemaGroup" // e.g. system catalog
  | SupportedObjectType;
