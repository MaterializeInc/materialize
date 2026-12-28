// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { DomView } from "./dom";
import { bytes, pair } from "./relations";
import results from "./results.ddp?raw";

it("keeps the focused editor and untouched cells while applying insertions, moves and withdrawals", () => {
  const host = document.createElement("div");
  document.body.append(host);
  try {
    const view = new DomView(host, results);
    const cells = (rows: string[]) =>
      rows.map((s, i) =>
        pair(
          1 + i * 2,
          `tuple(0,${2 + i * 2},${bytes(s)},${bytes(s.toLowerCase())})`,
        ),
      );
    const first = "<img src=x onerror=alert(1)>雪";
    view.update({
      settings: [pair(0, "tuple(2,0,0)")],
      column: [pair(0, bytes("value"))],
      cell: cells([first, "c"]),
    });
    const input = host.querySelector("input")!;
    input.focus();
    const td = host.querySelector("td");
    expect(td?.textContent).toBe(first);
    expect(host.querySelector("img")).toBeNull();
    view.update({ cell: cells([first, "b", "a"]) });
    expect(host.querySelector("td")).toBe(td);
    view.update({ click: [pair(-100, 1)] });
    expect(host.querySelector("tbody")?.textContent).toBe(first + "a");
    view.update({ click: [pair(-100, 2)] });
    expect(host.querySelector("tbody")?.textContent).toBe("ba");
    view.update({ term: [pair(0, bytes("雪"))], click: [] });
    expect(host.querySelector("tbody")?.textContent).toBe(first);
    expect(document.activeElement).toBe(input);
    view.update({ cell: [] });
    expect(host.querySelector("td")).toBeNull();
  } finally {
    host.remove();
  }
});

it("retracts attributes and updates the position of an existing node", () => {
  const view = new DomView(
    document.createElement("div"),
    `
    input point : (int,int);
    let nodes = point(i,_) |- (i,(0,0,"button"));
    let labels = point(i,0) |- (i,("disabled",""));
    output html = (nodes | map((i,n)->(i,n inject Node)))
        + (labels | map((i,v)->(i,v inject Attribute)))
        + (point | map((i,x)->(i,(x,10) inject Position)));
  `,
  );
  view.update({ point: [pair(1, 0)] });
  const el = view.element(1)!;
  expect(el).toBeDisabled();
  view.update({ point: [pair(1, 12)] });
  expect(view.element(1)).toBe(el);
  expect(el).not.toBeDisabled();
  expect(el.style.transform).toBe("translate(12px, 10px)");
});
