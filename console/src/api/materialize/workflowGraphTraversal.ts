// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import graph from "~/ddir/graph.ddp?raw";
import { pair, Relations } from "~/ddir/relations";

import type { DatabaseObject } from "./objects";
import {
  workflowGraphEdgeKey,
  type WorkflowGraphEdgeRow,
} from "./workflowGraphEdges";

export function workflowView() {
  const plan = new Relations(graph);
  const { id, label } = plan;
  let edges: WorkflowGraphEdgeRow[] = [];
  let nodeIds: string[] = [];
  return (
    input: WorkflowGraphEdgeRow[],
    root: string,
    objects: DatabaseObject[],
  ) => {
    const changed = plan.update({
      root: [pair(id(root), 1)],
      edge: input.map((e) => pair(id(e.childId), id(e.parentId))),
      objects: objects.map((o, i) => pair(id(o.id), i)),
    });
    if (changed.has("edges")) {
      edges = Array.from(plan.read("edges"), ([child, parent]) => ({
        childId: label(child),
        parentId: label(parent),
      })).sort((a, b) =>
        workflowGraphEdgeKey(a).localeCompare(workflowGraphEdgeKey(b)),
      );
    }
    if (changed.has("nodes"))
      nodeIds = Array.from(plan.read("nodes"), ([i]) => label(i)).sort();
    return {
      edges,
      nodeIds,
      objects: Array.from(plan.read("metadata"), ([, i]) => objects[i]),
    };
  };
}

export function traverseWorkflowGraph(
  edges: WorkflowGraphEdgeRow[],
  objectId: string,
) {
  return workflowView()(edges, objectId, []).edges;
}
