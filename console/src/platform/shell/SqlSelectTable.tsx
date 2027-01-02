// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import "./results.css";

import copyToClipboard from "copy-to-clipboard";
import { markdownTable } from "markdown-table";
import Papa from "papaparse";
import React, { useLayoutEffect, useRef } from "react";
import stringWidth from "string-width";

import { DomView } from "~/ddir/dom";
import { bytes, pair } from "~/ddir/relations";
import results from "~/ddir/results.ddp?raw";
import { useToast } from "~/hooks/useToast";
import { downloadFile } from "~/utils/downloadFile";

import { TABLE_PAGE_SIZE } from "./constants";

// SQL history mounts this host. Clipboard, download and the raw stream toggle
// need browser APIs or the shell's command store.
const SqlSelectTable = ({
  colNames,
  values,
  rawRows,
  local,
  showDiffs,
  onSubscribeChange,
}: {
  colNames: string[];
  values: string[][];
  rawRows?: unknown[][];
  local?: boolean;
  showDiffs?: boolean;
  onSubscribeChange?: () => void;
}) => {
  const root = useRef<HTMLDivElement>(null);
  const table = useRef<DomView | null>(null);
  const seq = useRef(0);
  const toast = useToast();
  useLayoutEffect(() => {
    const el = root.current!;
    table.current = new DomView(el, results);
    return () => {
      table.current = null;
      el.replaceChildren();
    };
  }, []);
  useLayoutEffect(() => {
    const el = root.current!;
    const view = table.current!;
    const stride = colNames.length + 1;
    view.update({
      column: colNames.map((name, c) => pair(c, bytes(name))),
      identity:
        rawRows?.map((row, r) =>
          pair(1 + r * stride, bytes(JSON.stringify(row))),
        ) ?? [],
      cell: values.flatMap((row, r) => {
        const id = 1 + r * stride;
        return row.map((v, c) =>
          pair(
            id,
            `tuple(${c},${id + c + 1},${bytes(v)},${bytes(v.toLowerCase())})`,
          ),
        );
      }),
      settings: [
        pair(
          0,
          `tuple(${TABLE_PAGE_SIZE},${Number(!!showDiffs)},${Number(!local && values.length > 0)})`,
        ),
      ],
      streaming: onSubscribeChange ? [pair(0, Number(!!showDiffs))] : [],
      click: [],
    });
    function search(e: Event) {
      if (e.target instanceof HTMLInputElement)
        view.update({
          term: [pair(0, bytes(e.target.value.toLowerCase()))],
          click: [],
        });
    }
    function click(e: MouseEvent) {
      if (!(e.target instanceof HTMLButtonElement)) return;
      const id = Number(e.target.dataset.node);
      if (id === -20) {
        copyToClipboard(
          markdownTable([colNames, ...values], { stringLength: stringWidth }),
          { format: "text/plain" },
        );
        toast({ description: "Results copied to clipboard" });
      } else if (id === -21) {
        downloadFile(
          "materialize_shell_export.csv",
          Papa.unparse([colNames, ...values]),
          { mimeType: "text/csv" },
        );
        toast({ description: "Results saved to CSV" });
      } else if (id === -22) onSubscribeChange?.();
      else view.update({ click: [pair(id, ++seq.current)] });
    }
    el.addEventListener("click", click);
    el.addEventListener("input", search);
    return () => {
      el.removeEventListener("click", click);
      el.removeEventListener("input", search);
    };
  }, [colNames, values, rawRows, local, showDiffs, onSubscribeChange, toast]);
  return <div className="ddir-results" ref={root} />;
};
export default SqlSelectTable;
