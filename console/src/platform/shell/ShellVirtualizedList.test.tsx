// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { fireEvent, screen, waitFor } from "@testing-library/react";
import { Setter } from "jotai";
import React, { useEffect } from "react";

import { renderComponent } from "~/test/utils";

import { clearListItemHeights } from "./heightByListItem";
import { ScrollMetrics } from "./scrollPosition";
import ShellVirtualizedList, {
  ShellVirtualizedListProvider,
} from "./ShellVirtualizedList";
import { historyIdsAtom } from "./store/shell";
import {
  ShellVirtualizedListContextData,
  useShellVirtualizedList,
} from "./useShellVirtualizedList";

vi.mock("./HistoryOutput", async () => {
  const { forwardRef } = await import("react");
  return {
    default: forwardRef<HTMLDivElement, { historyId: string }>(
      ({ historyId }, ref) => <div ref={ref}>{historyId}</div>,
    ),
  };
});

let shellList: ShellVirtualizedListContextData;

const CaptureShellList = () => {
  const value = useShellVirtualizedList();
  useEffect(() => {
    shellList = value;
  });
  return null;
};

async function renderShellList() {
  await renderComponent(
    <ShellVirtualizedListProvider>
      <CaptureShellList />
      <ShellVirtualizedList />
    </ShellVirtualizedListProvider>,
    {
      initializeState: async ({ set }: { set: Setter }) => {
        set(historyIdsAtom, ["1", "2", "3"]);
      },
    },
  );
  return screen.findByRole("list");
}

// jsdom has no layout, so report a size for the list's container and state the
// scroll metrics with each scroll event.
class ResizeObserverStub {
  constructor(private callback: ResizeObserverCallback) {}
  observe() {
    queueMicrotask(() => this.callback([], this));
  }
  unobserve() {}
  disconnect() {}
}

function scroll(list: HTMLElement, metrics: ScrollMetrics) {
  for (const [name, value] of Object.entries(metrics)) {
    Object.defineProperty(list, name, { value, configurable: true });
  }
  fireEvent.scroll(list);
}

describe("ShellVirtualizedList", () => {
  beforeEach(() => {
    vi.stubGlobal("ResizeObserver", ResizeObserverStub);
    vi.spyOn(HTMLElement.prototype, "getBoundingClientRect").mockReturnValue(
      new DOMRect(0, 0, 600, 437),
    );
  });

  afterEach(() => {
    vi.unstubAllGlobals();
    vi.restoreAllMocks();
    clearListItemHeights();
  });

  it("renders a row for each history item", async () => {
    const list = await renderShellList();

    await waitFor(() =>
      expect(
        screen.getAllByRole("listitem").map((row) => row.textContent),
      ).toEqual(["1", "2", "3"]),
    );
    expect(list).toHaveClass("shell-container");
  });

  it("starts with auto-scroll on when the rows fit in the list", async () => {
    await renderShellList();

    await waitFor(() => expect(shellList.shouldAutoScroll()).toBe(true));
  });

  it("turns auto-scroll off when the user scrolls up", async () => {
    const list = await renderShellList();
    scroll(list, { scrollTop: 3583, clientHeight: 437, scrollHeight: 4020 });
    expect(shellList.shouldAutoScroll()).toBe(true);

    scroll(list, { scrollTop: 3000, clientHeight: 437, scrollHeight: 4020 });

    expect(shellList.shouldAutoScroll()).toBe(false);
  });

  it("keeps auto-scroll off while the user scrolls down short of the bottom", async () => {
    const list = await renderShellList();
    scroll(list, { scrollTop: 3583, clientHeight: 437, scrollHeight: 4020 });
    scroll(list, { scrollTop: 3000, clientHeight: 437, scrollHeight: 4020 });

    scroll(list, { scrollTop: 3400, clientHeight: 437, scrollHeight: 4020 });

    expect(shellList.shouldAutoScroll()).toBe(false);
  });

  it("turns auto-scroll back on when the user scrolls to the bottom", async () => {
    const list = await renderShellList();
    scroll(list, { scrollTop: 3583, clientHeight: 437, scrollHeight: 4020 });
    scroll(list, { scrollTop: 3000, clientHeight: 437, scrollHeight: 4020 });

    scroll(list, { scrollTop: 3583, clientHeight: 437, scrollHeight: 4020 });

    expect(shellList.shouldAutoScroll()).toBe(true);
  });

  it("keeps auto-scroll on when new output scrolls past the user's position", async () => {
    const list = await renderShellList();
    scroll(list, { scrollTop: 3583, clientHeight: 437, scrollHeight: 4020 });

    scroll(list, { scrollTop: 3700, clientHeight: 437, scrollHeight: 4500 });

    expect(shellList.shouldAutoScroll()).toBe(true);
  });

  it("keeps auto-scroll on when the list settles 1px short of the bottom", async () => {
    const list = await renderShellList();
    scroll(list, { scrollTop: 3583, clientHeight: 437, scrollHeight: 4020 });

    scroll(list, { scrollTop: 3582, clientHeight: 437, scrollHeight: 4020 });

    expect(shellList.shouldAutoScroll()).toBe(true);
  });
});
