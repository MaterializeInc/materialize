// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import "./explorer.css";

import { chakra, HStack, StackProps, useTheme, VStack } from "@chakra-ui/react";
import React, { useCallback, useEffect, useLayoutEffect, useRef } from "react";
import {
  useLocation,
  useNavigate,
  useResolvedPath,
  useSearchParams,
} from "react-router-dom";

import { DomView } from "~/ddir/dom";
import explorer from "~/ddir/explorer.ddp?raw";
import { bytes, pair, routeSegments } from "~/ddir/relations";
import { DraggableEvent, useDrag } from "~/hooks/useDrag";
import { useAllObjectsLive } from "~/store/allObjectsCollection";
import { MaterializeTheme } from "~/theme";
import { kebabToTitleCase } from "~/util";

import { useAllNamespacesLive } from "./allNamespacesCollection";
import {
  OBJECT_TYPE_TO_LABEL,
  SUPPORTED_OBJECT_TYPES,
  SUPPORTED_SYSTEM_OBJECT_TYPES,
  SupportedObjectType,
} from "./ObjectExplorerNode";
import {
  relativeDatabasePath,
  relativeObjectPath,
  relativeSchemaPath,
} from "./routerHelpers";

export const ObjectExplorerNav = (props: StackProps) => {
  const containerRef = useRef<HTMLDivElement | null>(null);

  const { colors } = useTheme<MaterializeTheme>();

  const onObjectExplorerNavResize = useCallback(
    (_: PointerEvent, draggableEvent: DraggableEvent) => {
      if (!containerRef.current) {
        return;
      }
      const curWidth = containerRef.current.getBoundingClientRect().width;

      const newWidth = curWidth + (draggableEvent.pointDelta?.x ?? 0);
      containerRef.current.style.width = `${newWidth}px`;
    },
    [],
  );

  const handleRef = useRef<HTMLButtonElement | null>(null);
  useDrag({
    ref: handleRef,
    onDrag: (...rest) => {
      onObjectExplorerNavResize(...rest);
    },
    onStart: () => {
      document.body.style.setProperty("cursor", "ew-resize");
    },
    onStop: () => {
      document.body.style.removeProperty("cursor");
    },
  });

  useEffect(() => {
    return () => {
      // In case this component unmounts before onStop is called
      document.body.style.removeProperty("cursor");
    };
  }, []);

  return (
    <HStack
      bg={colors.background.secondary}
      borderRightWidth={1}
      borderColor={colors.border.primary}
      alignItems="stretch"
      alignSelf="stretch"
      height="100%"
      flexShrink="0"
      minWidth="336px"
      maxWidth="600px"
      ref={containerRef}
      spacing="0"
      position="relative"
      px="2"
      py="6"
      width="336px"
    >
      <VStack width="100%" height="100%" spacing="2" alignItems="flex-start">
        {props.children}
      </VStack>
      <chakra.button
        height="100%"
        width="3"
        position="absolute"
        backgroundColor="transparent"
        zIndex={1}
        right="0"
        ref={handleRef}
        cursor="ew-resize"
      />
    </HStack>
  );
};

const kindId = (type: string) =>
  1 + SUPPORTED_OBJECT_TYPES.indexOf(type as SupportedObjectType);
const kinds = SUPPORTED_OBJECT_TYPES.map((type) =>
  pair(
    kindId(type),
    `tuple(${bytes(OBJECT_TYPE_TO_LABEL[type])},${bytes(kebabToTitleCase(type))},${Number(SUPPORTED_SYSTEM_OBJECT_TYPES.includes(type))})`,
  ),
);

function mount(el: HTMLElement) {
  const ids = new Map<string, number>();
  function id(group: string, key: string | null) {
    if (!key) return 0;
    const symbol = group + ":" + key;
    if (!ids.has(symbol)) ids.set(symbol, (ids.size + 1) * 128);
    return ids.get(symbol)!;
  }
  return { view: new DomView(el, explorer), id, sequence: 0 };
}

// React owns the resizable panel, router and existing scoped subscription lifetimes.
// The subtree inside the mount belongs exclusively to DDIR.
export const ObjectExplorer = () => {
  const root = useRef<HTMLDivElement>(null);
  const session = useRef<ReturnType<typeof mount> | null>(null);
  const schemas = useAllNamespacesLive();
  const objects = useAllObjectsLive();
  const location = useLocation();
  const base = useResolvedPath("..").pathname.replace(/\/$/, "") + "/";
  const navigate = useNavigate();
  const [params, setParams] = useSearchParams();
  useLayoutEffect(() => {
    const el = root.current!;
    session.current = mount(el);
    return () => {
      session.current = null;
      el.replaceChildren();
    };
  }, []);
  useLayoutEffect(() => {
    const { view, id } = session.current!;
    view.update({
      kind: kinds,
      namespace: schemas.data.map((s) =>
        pair(
          id("schema", s.schemaId),
          `tuple(${id("db", s.databaseId)},${bytes(s.databaseName ?? "")},${bytes(base + relativeDatabasePath(s))},${bytes(s.schemaName ?? "")},${bytes(base + relativeSchemaPath({ ...s, schemaName: s.schemaName ?? "" }))})`,
        ),
      ),
      item: objects.data.map((o) =>
        pair(
          id("object", o.id),
          `tuple(${id("schema", o.schemaId)},${kindId(o.objectType)},${Number(o.sourceType === "progress")},${bytes(o.name)},${bytes(o.name.toLowerCase())},${bytes(base + relativeObjectPath({ ...o, objectName: o.name }))})`,
        ),
      ),
      status: [
        pair(
          0,
          schemas.isError || objects.isError
            ? 2
            : Number(schemas.snapshotComplete && objects.snapshotComplete),
        ),
      ],
      click: [],
    });
  }, [
    base,
    objects.data,
    objects.isError,
    objects.snapshotComplete,
    schemas.data,
    schemas.isError,
    schemas.snapshotComplete,
  ]);
  useLayoutEffect(() => {
    const name = params.get("name") ?? "";
    session.current!.view.update({
      route: routeSegments(location.pathname),
      query: [pair(0, `tuple(${bytes(name)},${bytes(name.toLowerCase())})`)],
      filterKind: params
        .getAll("object_type[]")
        .map(kindId)
        .filter(Boolean)
        .map((k) => pair(k, 1)),
      click: [],
    });
  }, [location.pathname, params]);
  useLayoutEffect(() => {
    const el = root.current!;
    const state = session.current!;
    const follow = (path: string) =>
      navigate({ pathname: path, search: location.search });
    function click(event: MouseEvent) {
      const target =
        event.target instanceof Element
          ? event.target.closest("button,a")
          : null;
      if (
        !target ||
        event.ctrlKey ||
        event.metaKey ||
        event.shiftKey ||
        event.altKey ||
        event.button !== 0
      )
        return;
      event.preventDefault();
      if (target instanceof HTMLAnchorElement) {
        follow(target.pathname);
        return;
      }
      const changes = state.view.update({
        click: [
          pair(Number(target.getAttribute("data-node")), ++state.sequence),
        ],
      });
      for (const [action, key] of changes) {
        if (action === "navigate") {
          const path = state.view.element(key + 1)?.getAttribute("href");
          if (path) follow(path);
        }
        if (action === "toggle") {
          const next = new URLSearchParams(params);
          const type = SUPPORTED_OBJECT_TYPES[key - 1];
          if (next.getAll("object_type[]").includes(type))
            next.delete("object_type[]", type);
          else next.append("object_type[]", type);
          setParams(next, { replace: true });
        }
      }
    }
    function search(event: Event) {
      if (
        !(event.target instanceof HTMLInputElement) ||
        (event instanceof InputEvent && event.isComposing)
      )
        return;
      const next = new URLSearchParams(params);
      next.set("name", event.target.value);
      setParams(next, { replace: true });
    }
    el.addEventListener("click", click);
    el.addEventListener("input", search);
    return () => {
      el.removeEventListener("click", click);
      el.removeEventListener("input", search);
    };
  }, [location.search, navigate, params, setParams]);
  return (
    <ObjectExplorerNav>
      <div ref={root} className="ddir-explorer" />
    </ObjectExplorerNav>
  );
};
