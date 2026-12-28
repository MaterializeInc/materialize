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
import {
  clampEdgePoints,
  type DagreGraph,
} from "~/components/Graph/dagreGraphHelpers";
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

function mount(root: HTMLElement, panel: HTMLElement) {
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
  return {
    view: new DomView(root, workflow, new Map([[-1, panel]])),
    seq: 0,
    id,
    names,
  };
}

// Dagre supplies the bend points. The dataflow picks the anchor as statuses change.
function curve(points: { x: number; y: number }[], bottom: number) {
  const [start, ...rest] = points;
  let path = `M${start.x},${bottom}`;
  for (const [i, p] of rest.entries()) {
    const next = rest[i + 1];
    path += next
      ? ` Q${p.x},${p.y} ${(p.x + next.x) / 2},${(p.y + next.y) / 2}`
      : ` L${p.x},${p.y}`;
  }
  return bytes(path);
}

// The toolbar lives outside the camera transform. Both outlets share one program.
export const WorkflowNodes = ({
  panel,
  graph,
  nodeMap,
  lagMap,
  selected,
  select,
}: {
  panel: React.RefObject<HTMLDivElement | null>;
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
    const controls = panel.current!;
    session.current = mount(el, controls);
    return () => {
      session.current = null;
      el.replaceChildren();
      controls.replaceChildren();
    };
  }, [panel]);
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
      click: [],
    });
  }, [nodeMap, lagMap]);
  useLayoutEffect(() => {
    const { id, view } = session.current!;
    const { width, height } = graph.graph();
    view.update({
      placement: graph.nodes().map((key) => {
        const n = graph.node(key);
        return pair(
          id(key),
          `tuple(${Math.round(n.x)},${Math.round(n.y)},${NODE_WIDTH},${NODE_HEIGHT_WITH_STATUS})`,
        );
      }),
      curve: graph.edges().map((edge) => {
        const { v, w } = edge;
        const points = clampEdgePoints(
          graph.edge(edge).points,
          width!,
          height!,
        );
        const top = graph.node(v).y - NODE_HEIGHT_WITH_STATUS / 2;
        return pair(
          id("edge:" + v + ":" + w),
          "tuple(" +
            [
              id(v),
              id(w),
              curve(points, top + BASE_NODE_HEIGHT),
              curve(points, top + NODE_HEIGHT_WITH_STATUS),
            ].join(",") +
            ")",
        );
      }),
      click: [],
    });
  }, [graph]);
  useLayoutEffect(() => {
    const el = root.current!;
    const controls = panel.current!;
    const state = session.current!;
    function preview(event: Event) {
      const button =
        event.target instanceof Element ? event.target.closest("button") : null;
      const show = event.type === "pointerover" || event.type === "focusin";
      state.view.update({
        click: [],
        preview: show && button ? [pair(Number(button.dataset.node), 1)] : [],
      });
    }
    const events = ["pointerover", "pointerout", "focusin", "focusout"];
    for (const name of events) controls.addEventListener(name, preview);
    state.view.update({ selected: [pair(state.id(selected), 1)], click: [] });
    function choose(event: MouseEvent) {
      const button =
        event.target instanceof Element ? event.target.closest("button") : null;
      if (!button) return;
      const changes = state.view.update({
        preview: [],
        click: [pair(Number(button.dataset.node), ++state.seq)],
      });
      for (const [name, n] of changes)
        if (name === "pick") select(state.names.get(n)!);
    }
    el.addEventListener("click", choose);
    controls.addEventListener("click", choose);
    return () => {
      el.removeEventListener("click", choose);
      controls.removeEventListener("click", choose);
      for (const name of events) controls.removeEventListener(name, preview);
    };
  }, [selected, select, panel]);
  return <div ref={root} className="ddir-workflow" />;
};
