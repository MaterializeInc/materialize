// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import "./mount.css";

import React, { useLayoutEffect, useRef } from "react";
import { useHref, useNavigate } from "react-router-dom";

import { DomView } from "./dom";

export const Mount = ({
  program,
  inputs,
  className,
  action,
}: {
  program: string;
  inputs: Record<string, string[]>;
  className: string;
  action?: (name: string) => void;
}) => {
  const root = useRef<HTMLDivElement>(null);
  const engine = useRef<DomView | null>(null);
  const navigate = useNavigate();
  const base = useHref("/").replace(/\/$/, "");
  useLayoutEffect(() => {
    const el = root.current!;
    engine.current = new DomView(el, program);
    return () => {
      el.replaceChildren();
      engine.current = null;
    };
  }, [program]);
  useLayoutEffect(() => {
    engine.current!.update(inputs);
  }, [program, inputs]);
  return (
    <div
      ref={root}
      className={className}
      onClick={(event) => {
        if (
          event.button ||
          event.metaKey ||
          event.ctrlKey ||
          event.shiftKey ||
          event.altKey
        )
          return;
        const el =
          event.target instanceof Element
            ? event.target.closest("a,button")
            : null;
        if (!(el instanceof HTMLElement)) return;
        if (el.dataset.action) {
          event.preventDefault();
          action?.(el.dataset.action);
        } else if (
          el instanceof HTMLAnchorElement &&
          el.origin === location.origin
        ) {
          event.preventDefault();
          const path =
            base && el.pathname.startsWith(base + "/")
              ? el.pathname.slice(base.length)
              : el.pathname;
          navigate(path + el.search + el.hash);
        }
      }}
    />
  );
};
