// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import "./workflow.css";

import React, { useLayoutEffect, useRef } from "react";

import { formatFullyQualifiedObjectName } from "~/api/materialize";
import type { LagMap } from "~/api/materialize/cluster/materializationLag";
import type { WorkflowGraphCanvasNode } from "~/api/materialize/workflowGraphNodes";
import type { DagreGraph } from "~/components/Graph/dagreGraphHelpers";
import { DomView } from "~/ddir/dom";
import { bytes, pair } from "~/ddir/relations";
import workflow from "~/ddir/workflow.ddp?raw";
import {
  formatLagInfoSimple,
  formatObjectType,
} from "~/platform/clusters/format";

export const NODE_WIDTH = 282;
export const BASE_NODE_HEIGHT = 60;
export const NODE_HEIGHT_WITH_STATUS = 100;

function mount(root: HTMLElement) {
  const keys = new Map<string, number>();
  const names = new Map<number, string>();
  function id(name: string) {
    if (!keys.has(name)) {
      const n = (keys.size + 1) * 8;
      keys.set(name, n);
      names.set(n, name);
    }
    return keys.get(name)!;
  }
  return { view: new DomView(root, workflow), seq: 0, id, names };
}

// The existing camera and SVG edge layer share Dagre's layout coordinates.
export const WorkflowNodes = ({
  graph,
  nodeMap,
  lagMap,
  selected,
  select,
}: {
  graph: DagreGraph;
  nodeMap: Map<string, WorkflowGraphCanvasNode>;
  lagMap?: LagMap;
  selected: string;
  select: (id: string) => void;
}) => {
  const root = useRef<HTMLDivElement>(null);
  const session = useRef<ReturnType<typeof mount> | null>(null);
  useLayoutEffect(() => {
    const el = root.current!;
    session.current = mount(el);
    return () => {
      session.current = null;
      el.replaceChildren();
    };
  }, []);
  useLayoutEffect(() => {
    const { id, view } = session.current!;
    view.update({
      details: Array.from(nodeMap, ([key, n]) => {
        const namespace = n.databaseName
          ? n.databaseName + "." + n.schemaName
          : n.schemaName;
        const labels = [
          namespace,
          n.name,
          formatFullyQualifiedObjectName(n),
          formatObjectType(n),
          n.clusterName ?? "",
          n.sourceStatus ?? "",
        ];
        return pair(id(key), "tuple(" + labels.map(bytes).join(",") + ")");
      }),
      lag: Array.from(lagMap ?? [], ([key, value]) =>
        pair(
          id(key),
          `tuple(${Number(value.hydrated !== false)},${Number(!!value.isOutdated)},${bytes(formatLagInfoSimple(value))})`,
        ),
      ),
      placement: graph.nodes().map((key) => {
        const n = graph.node(key);
        return pair(
          id(key),
          `tuple(${Math.round(n.x)},${Math.round(n.y)},${NODE_WIDTH},${NODE_HEIGHT_WITH_STATUS})`,
        );
      }),
      link: graph.edges().map(({ v, w }) => pair(id(v), id(w))),
      click: [],
    });
  }, [nodeMap, graph, lagMap]);
  useLayoutEffect(() => {
    const el = root.current!;
    const state = session.current!;
    state.view.update({ selected: [pair(state.id(selected), 1)], click: [] });
    function choose(event: MouseEvent) {
      const button =
        event.target instanceof Element ? event.target.closest("button") : null;
      if (!button) return;
      const changes = state.view.update({
        click: [pair(Number(button.dataset.node), ++state.seq)],
      });
      for (const [name, n] of changes)
        if (name === "pick") select(state.names.get(n)!);
    }
    el.addEventListener("click", choose);
    return () => el.removeEventListener("click", choose);
  }, [selected, select]);
  return <div ref={root} className="ddir-workflow" />;
};
