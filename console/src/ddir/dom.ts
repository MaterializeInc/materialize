// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { SUPPORT_URL } from "~/externalUrls";

import html from "./html.ddp?raw";
import { wasm } from "./module";
import { InputSets } from "./relations";
import { Runtime } from "./runtime";

const svg = new Set(["svg", "path"]);
const tags = new Set(
  "section aside nav div h1 h2 h3 footer small b strong span input i code p table thead tbody tr th td button ul ol li label a".split(
    " ",
  ),
);
const attrs = new Set(
  "class title type disabled placeholder aria-label aria-selected aria-expanded aria-pressed aria-current aria-live data-action data-width data-color data-testid data-kind data-path href role d aria-hidden".split(
    " ",
  ),
);
const decoder = new TextDecoder();
const text = (csv: string) =>
  csv ? decoder.decode(Uint8Array.from(csv.split(",").map(Number))) : "";
const number = new Intl.NumberFormat(undefined, { maximumFractionDigits: 6 });
type NodeSpec = { tag: string; parent: number; order: number };
type Value = NodeSpec | string;
type Change = { id: number; name: string; value: Value; diff: number };

function decode(id: number, raw: string, diff: number): Change {
  const node = /^inject\(0,tuple\((-?\d+),(-?\d+),list\(([\d,]*)\)\)\)$/.exec(
    raw,
  );
  if (node) {
    const tag = text(node[3]);
    if (!tags.has(tag) && !svg.has(tag))
      throw Error("Unsupported DDIR element");
    return {
      id,
      name: "node",
      value: { tag, parent: +node[1], order: +node[2] },
      diff,
    };
  }
  const attr = /^inject\(1,tuple\(list\(([\d,]*)\),list\(([\d,]*)\)\)\)$/.exec(
    raw,
  );
  if (attr) {
    const name = text(attr[1]),
      value = text(attr[2]);
    if (!attrs.has(name)) throw Error("Unsupported DDIR attribute");
    if (
      name === "href" &&
      value !== SUPPORT_URL &&
      (!value.startsWith("/") ||
        new URL(value, location.origin).origin !== location.origin)
    )
      throw Error("Expected a local route");
    return { id, name, value, diff };
  }
  const label = /^inject\(2,list\(([\d,]*)\)\)$/.exec(raw);
  if (label) return { id, name: "text", value: text(label[1]), diff };
  const decimal = /^inject\(3,([0-9.eE+-]+)\)$/.exec(raw);
  if (decimal)
    return { id, name: "text", value: number.format(Number(decimal[1])), diff };
  const position = /^inject\(4,tuple\((-?\d+),(-?\d+)\)\)$/.exec(raw);
  if (position)
    return {
      id,
      name: "position",
      value: "translate(" + position[1] + "px," + position[2] + "px)",
      diff,
    };
  throw Error("Unknown HTML fact");
}

type ElementRecord = { el: HTMLElement | SVGElement; order: number };
export class DomView {
  private runtime: Runtime;
  private inputs = new InputSets();
  private nodes = new Map<number, ElementRecord>();
  constructor(
    private root: HTMLElement,
    program: string,
    private outlets: ReadonlyMap<number, HTMLElement> = new Map(),
  ) {
    this.runtime = new Runtime(wasm, html + "\n" + program);
  }

  update(input: Record<string, Iterable<string>>) {
    const changes = this.inputs.diff(input);
    const effects: [string, number, number][] = [];
    if (!changes.length) return effects;
    const batch: Change[] = [];
    for (const [name, id, value, diff] of this.runtime.changes(changes)) {
      if (name === "html") batch.push(decode(id, value, diff));
      else if (diff > 0) effects.push([name, id, Number(value)]);
    }
    this.apply(batch);
    return effects;
  }

  element(id: number) {
    return this.nodes.get(id)?.el;
  }

  private apply(batch: Change[]) {
    // A move can retract and insert the same node in either order within one tick.
    const moved = new Map<number, NodeSpec>();
    for (const { id, name, value, diff } of batch) {
      if (name === "node" && diff > 0) moved.set(id, value as NodeSpec);
    }
    for (const { id, name, diff } of batch) {
      if (name !== "node" || diff > 0) continue;
      this.element(id)?.remove();
      if (!moved.has(id)) this.nodes.delete(id);
    }
    for (const [id, { order, tag }] of moved) {
      const el =
        this.element(id) ??
        (svg.has(tag)
          ? document.createElementNS("http://www.w3.org/2000/svg", tag)
          : document.createElement(tag));
      if (el.localName !== tag) throw Error("Inconsistent DDIR element");
      el.dataset.node = String(id);
      this.nodes.set(id, { el, order });
    }
    for (const [id, { parent, order }] of [...moved].sort(
      (a, b) => a[1].order - b[1].order,
    )) {
      const container = parent
        ? (this.outlets.get(parent) ?? this.element(parent))
        : this.root;
      if (!container) throw Error("Missing DDIR parent " + parent);
      let before: Element | null = null;
      let prev = container.lastElementChild as HTMLElement | null;
      while (prev) {
        const sibling = Number(prev.dataset.node);
        const rank = this.nodes.get(sibling)!.order;
        if (rank < order || (rank === order && sibling < id)) break;
        before = prev;
        prev = prev.previousElementSibling as HTMLElement | null;
      }
      container.insertBefore(this.element(id)!, before);
    }
    for (const { id, name, value, diff } of batch) {
      const el = this.element(id);
      if (!el || name === "node") continue;
      const next = diff > 0 ? String(value) : "";
      if (name === "text") {
        if (el instanceof HTMLInputElement) {
          if (document.activeElement !== el || el.value === el.defaultValue)
            el.value = next;
          el.defaultValue = next;
        } else if (el.firstChild?.nodeType === Node.TEXT_NODE)
          el.firstChild.textContent = next;
        else if (next) el.prepend(document.createTextNode(next));
      } else if (name === "data-width") {
        el.style.width = next
          ? Math.max(0, Math.min(100, Number(next))) + "%"
          : "";
      } else if (name === "data-color") {
        el.style.backgroundColor = next;
      } else if (name === "position") {
        el.style.position = next ? "absolute" : "";
        el.style.transform = next;
      } else if (diff > 0) el.setAttribute(name, next);
      else el.removeAttribute(name);
    }
  }
}
