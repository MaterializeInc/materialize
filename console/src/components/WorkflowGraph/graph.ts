// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import type { DagreGraph } from "~/components/Graph/dagreGraphHelpers";
import graphProgram from "~/ddir/graph.ddp?raw";
import { pair, Relations } from "~/ddir/relations";

const plans = new WeakMap<DagreGraph, Relations>();

function relatives(
  root: string,
  graph: DagreGraph,
  direction: "upstream" | "downstream",
) {
  let plan = plans.get(graph);
  if (!plan) {
    plan = new Relations(graphProgram);
    const { id } = plan;
    plan.update({ edge: graph.edges().map(({ v, w }) => pair(id(w), id(v))) });
    plans.set(graph, plan);
  }
  const { id, label } = plan;
  plan.update({ root: [pair(id(root), 1)] });
  return Array.from(plan.read(direction), ([n]) => label(n)).filter(
    (name) => name !== root,
  );
}

export const getUpstreamNodes = (id: string, graph: DagreGraph) =>
  relatives(id, graph, "upstream");
export const getDownstreamNodes = (id: string, graph: DagreGraph) =>
  relatives(id, graph, "downstream");
