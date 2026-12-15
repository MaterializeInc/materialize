// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import React from "react";

import { SchemaObject } from "~/api/materialize";
import {
  relativeDatabasePath,
  relativeObjectPath,
} from "~/platform/object-explorer/routerHelpers";
import { useRegionSlug } from "~/store/environments";

export type RoutableObjectType =
  "source" | "sink" | "index" | "materialized-view";

export const regionPath = (regionSlug: string) => {
  return `/regions/${regionSlug}`;
};

export type ClusterPathParams = {
  id: string;
  name: string;
};

export const absoluteClusterPath = (
  regionSlug: string,
  cluster: ClusterPathParams,
) => `${regionPath(regionSlug)}/clusters/${relativeClusterPath(cluster)}`;

/** The Freshness page, optionally opened on a given cluster. */
export const absoluteFreshnessPath = (
  regionSlug: string,
  clusterId?: string,
) =>
  clusterId
    ? `${regionPath(regionSlug)}/freshness?cluster=${encodeURIComponent(clusterId)}`
    : `${regionPath(regionSlug)}/freshness`;

/** An object's detail drawer, on Monitoring's Objects page. */
export const absoluteMaintainedObjectPath = (
  regionSlug: string,
  objectId: string,
) => `${regionPath(regionSlug)}/maintained-objects/${objectId}`;

/** The search param that opens an object's detail drawer on a given tab. */
export const MAINTAINED_OBJECT_TAB_PARAM = "tab";

/** An object's detail drawer, opened on the tab that holds its critical path. */
export const absoluteMaintainedObjectFreshnessPath = (
  regionSlug: string,
  objectId: string,
) =>
  `${absoluteMaintainedObjectPath(regionSlug, objectId)}?${MAINTAINED_OBJECT_TAB_PARAM}=freshness`;

export const relativeClusterPath = (cluster: ClusterPathParams) =>
  `${cluster.id}/${encodeURIComponent(cluster.name)}`;

/**
 * Function to switch to another cluster, while maintaining the rest of the route.
 */
export function replaceClusterIdAndName({
  pathname,
  currentClusterId,
  currentClusterName,
  targetCluster,
}: {
  pathname: string;
  currentClusterId: string;
  currentClusterName: string;
  targetCluster: ClusterPathParams;
}) {
  const toReplace = `${currentClusterId}/${currentClusterName}`;
  const replacement = `${targetCluster.id}/${targetCluster.name}`;
  return pathname.replace(toReplace, replacement);
}

export const ENVIRONMENT_NOT_READY_SLUG = "environment-not-ready";

export const environmentNotReadyPath = `/${ENVIRONMENT_NOT_READY_SLUG}`;

export const SHELL_SLUG = "shell";

export const shellPath = (regionSlug: string) => {
  return `${regionPath(regionSlug)}/${SHELL_SLUG}`;
};

export { shellPath as homePagePath };

export interface ObjectPathParams {
  databaseName: string | null;
  schemaName: string;
  objectType: string;
  objectName: string;
  id: string;
}

export function databasePath(regionSlug: string, databaseName: string) {
  return `${regionPath(regionSlug)}/objects/${relativeDatabasePath({ databaseName })}`;
}
export function objectExplorerObjectPath(
  regionSlug: string,
  params: ObjectPathParams,
) {
  return `${regionPath(regionSlug)}/objects/${relativeObjectPath(params)}`;
}

export function useBuildObjectPath() {
  const regionSlug = useRegionSlug();
  return (params: ObjectPathParams, _basePath?: string) =>
    objectExplorerObjectPath(regionSlug, params);
}

export interface ObjectWithoutTypePathParams {
  databaseName: string | null;
  schemaName: string;
  name: string;
  id: string;
}

export function useBuildMaterializedViewPath() {
  const regionSlug = useRegionSlug();
  return (params: ObjectWithoutTypePathParams) =>
    `${regionPath(regionSlug)}/objects/${relativeObjectPath({
      ...params,
      objectName: params.name,
      objectType: "materialized-view",
    })}`;
}

export function useBuildIndexPath() {
  const regionSlug = useRegionSlug();
  return (params: ObjectWithoutTypePathParams) =>
    objectExplorerObjectPath(regionSlug, {
      ...params,
      objectName: params.name,
      objectType: "index",
    });
}

export function useBuildSinkPath() {
  const regionSlug = useRegionSlug();
  const build = useBuildObjectPath();

  return (params: ObjectWithoutTypePathParams) =>
    build(
      { ...params, objectName: params.name, objectType: "sink" },
      `${regionPath(regionSlug)}/sinks/`,
    );
}

export function useBuildSourcePath() {
  const regionSlug = useRegionSlug();
  const build = useBuildObjectPath();

  return (params: ObjectWithoutTypePathParams) =>
    build(
      { ...params, objectName: params.name, objectType: "source" },
      `${regionPath(regionSlug)}/sources/`,
    );
}

export interface WorkflowGraphPathParams {
  type: string;
  databaseObject: SchemaObject;
  clusterId?: string | null;
  clusterName?: string | null;
}

export function useBuildWorkflowGraphPath() {
  const regionSlug = useRegionSlug();
  return React.useCallback(
    (params: WorkflowGraphPathParams) =>
      `${objectExplorerObjectPath(regionSlug, {
        ...params.databaseObject,
        objectName: params.databaseObject.name,
        objectType: params.type,
      })}/workflow`,
    [regionSlug],
  );
}

export const relativeQueryHistoryPath = (executionId: string) =>
  `${executionId}`;

export const newConnectionPath = (regionSlug: string) => {
  return `${regionPath(regionSlug)}/sources/new/connection`;
};

/** The account-level support page. */
export const SUPPORT_PAGE_PATH = "/support";

/** The support page with the new ticket form open. */
export const NEW_SUPPORT_TICKET_PATH = `${SUPPORT_PAGE_PATH}/new`;

/** The support page with one of the user's tickets open. */
export const SUPPORT_TICKET_PATH = `${SUPPORT_PAGE_PATH}/tickets/:ticketId`;

export const supportTicketPath = (ticketId: string) =>
  `${SUPPORT_PAGE_PATH}/tickets/${encodeURIComponent(ticketId)}`;

/** The account-level page listing the organization's BYOC stacks. */
export const BYOC_PATH = "/byoc";

/** The setup wizard for a new BYOC stack. */
export const BYOC_NEW_STACK_PATH = `${BYOC_PATH}/new`;

/** The setup wizard's grant step for a stack it already created. */
export const byocStackGrantPath = (stackName: string) =>
  `${BYOC_NEW_STACK_PATH}?stack=${encodeURIComponent(stackName)}`;

/** A BYOC stack's page: its deployment progress, then its details. */
export const byocStackPath = (stackName: string) =>
  `${BYOC_PATH}/${encodeURIComponent(stackName)}`;
