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
import tabs from "./tabs.ddp?raw";
import workflow from "./workflow.ddp?raw";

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

it("compares pinned multiset results across reorder, duplicated values and withdrawals", () => {
  const host = document.createElement("div");
  const view = new DomView(host, results);
  const rows = (data: string[]) =>
    view.update({
      settings: [pair(0, "tuple(20,0,1)")],
      column: [pair(0, bytes("label"))],
      streaming: [pair(0, 0)],
      identity: data.map((s, i) => pair(2 * i + 1, bytes(s))),
      cell: data.map((s, i) =>
        pair(2 * i + 1, `tuple(0,${2 * i + 2},${bytes(s)},${bytes(s)})`),
      ),
      click: [],
    });
  rows(["a", "b", "a"]);
  view.update({ click: [pair(-23, 1)] });
  expect(host.querySelectorAll("td")).toHaveLength(0);
  rows(["a", "a", "b"]);
  expect(host.querySelectorAll("td")).toHaveLength(0);
  rows(["b", "c", "a"]);
  expect(host.querySelector('[data-kind="added"] td')).toHaveTextContent("c");
  expect(host.querySelector('[data-kind="removed"] td')).toHaveTextContent("a");
  expect(host.querySelector(".retractions")).toHaveTextContent("1");
  view.update({ click: [pair(-24, 2)] });
  expect(host.querySelector("tbody")).toHaveTextContent("bca");
  rows([]);
  expect(host.querySelector(".retractions")).toHaveTextContent("3");
  view.update({ click: [pair(-24, 3)] });
  expect(host.querySelector("tbody")).toHaveTextContent("aba");
  view.update({ click: [pair(-23, 4)] });
  expect(host.querySelectorAll("td")).toHaveLength(0);
  expect(host.querySelector(".retractions")).toBeNull();
});

it("deduplicates intersecting paths and updates the pinned impact when dependencies change", () => {
  const host = document.createElement("div");
  const controls = document.createElement("div");
  const view = new DomView(host, workflow, new Map([[-1, controls]]));
  const ids = [8, 16, 24, 32];
  const edges = [
    [8, 16],
    [8, 24],
    [16, 32],
    [24, 32],
  ];
  const curves = () =>
    edges.map(([from, to], i) =>
      pair(
        80 + i,
        `tuple(${from},${to},${bytes("M0,60 L1,200")},${bytes("M0,100 L1,200")})`,
      ),
    );
  view.update({
    placement: ids.map((i) => pair(i, "tuple(140,50,280,100)")),
    details: ids.map((i) =>
      pair(
        i,
        "tuple(" +
          ["schema", "object" + i, "path", "Table", "", ""]
            .map(bytes)
            .join(",") +
          ")",
      ),
    ),
    selected: [pair(8, 1)],
    curve: curves(),
  });
  expect(view.element(80)?.namespaceURI).toBe("http://www.w3.org/2000/svg");
  const path = view.element(80);
  expect(path).toHaveAttribute("d", "M0,60 L1,200");
  view.update({ lag: [pair(8, `tuple(1,0,${bytes("1s")})`)] });
  expect(view.element(80)).toBe(path);
  expect(path).toHaveAttribute("d", "M0,100 L1,200");
  view.update({ click: [pair(-11, 1)] });
  expect(controls.querySelector("section strong")).toHaveTextContent("4");
  expect(view.element(32)).toHaveAttribute("data-kind", "affected");
  view.update({ click: [pair(-12, 2)] });
  view.update({ click: [], selected: [pair(16, 1)] });
  view.update({ click: [pair(-11, 3)] });
  expect(view.element(32)).toHaveAttribute("data-kind", "shared");
  expect(view.element(14)).toHaveTextContent("2");
  expect(view.element(22)).toHaveTextContent("0");
  view.update({ click: [], preview: [pair(13, 1)] });
  expect(host.querySelectorAll('[data-kind="recovering"]')).toHaveLength(2);
  expect(view.element(32)).toHaveAttribute("data-kind", "shared");
  view.update({ preview: [] });
  view.update({ click: [pair(13, 4)] });
  expect(controls.querySelectorAll(".removed")).toHaveLength(2);
  expect(view.element(22)).toHaveTextContent("2");
  edges.push([32, 24], [24, 16]);
  view.update({ click: [], curve: curves() });
  expect(controls.querySelectorAll(".removed")).toHaveLength(1);
  expect(view.element(22)).toHaveTextContent("3");
  view.update({ click: [pair(-13, 5)] });
  expect(controls.querySelectorAll(".removed")).toHaveLength(0);
  expect(host.querySelectorAll("path.blocked")).toHaveLength(0);
  expect(host.querySelectorAll("[data-kind]")).toHaveLength(0);
});

it("matches exact tabs and nested routes without replacing links", () => {
  const host = document.createElement("div");
  const view = new DomView(host, tabs);
  const links = ["/a", "/a/objects"];
  view.update({
    tab: links.map((path, i) =>
      pair(
        i + 1,
        `tuple(${bytes("tab" + i)},${bytes(path + "?replica=one")},${bytes(path)},${1 - i})`,
      ),
    ),
    route: [pair(0, bytes("/a"))],
  });
  const first = host.querySelector("a");
  expect(first).toHaveAttribute("aria-current", "page");
  view.update({
    route: ["/a/objects/views", "/a/objects", "/a"].map((path, i) =>
      pair(i, bytes(path)),
    ),
  });
  expect(host.querySelector("a")).toBe(first);
  expect(first).not.toHaveAttribute("aria-current");
  expect(host.querySelector("[aria-current]")).toHaveAttribute(
    "href",
    "/a/objects?replica=one",
  );
});
