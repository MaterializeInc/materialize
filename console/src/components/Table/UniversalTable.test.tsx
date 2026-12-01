// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { createColumnHelper, Row } from "@tanstack/react-table";
import { screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import React from "react";

import { renderComponent } from "~/test/utils";

import { sortingFunctions } from "./tableColumnBuilders";
import { UniversalTableFeatures } from "./tableFeatures";
import { TablePagination } from "./TablePagination";
import { TableSearch } from "./TableSearch";
import { UniversalTable } from "./UniversalTable";
import { useUniversalTable } from "./useUniversalTable";

interface TestCluster {
  id: string;
  name: string;
  replicas: number;
  size: string | null;
}

const testData: TestCluster[] = [
  { id: "1", name: "analytics", replicas: 2, size: "25cc" },
  { id: "2", name: "default", replicas: 1, size: "100cc" },
  { id: "3", name: "prod", replicas: 3, size: null },
  { id: "4", name: "staging", replicas: 1, size: "50cc" },
  { id: "5", name: "batch", replicas: 2, size: "200cc" },
];

const columnHelper = createColumnHelper<UniversalTableFeatures, TestCluster>();

const columns = columnHelper.columns([
  columnHelper.accessor("name", {
    header: "Name",
    sortFn: "alphanumeric",
  }),
  columnHelper.accessor("replicas", {
    header: "Replicas",
    sortFn: "basic",
  }),
  columnHelper.accessor("size", {
    header: "Size",
    sortFn: sortingFunctions.nullsLast,
    cell: (info) => info.getValue() ?? "-",
    meta: {
      tooltip: "Cluster size configuration",
    },
  }),
]);

const BasicTable = ({
  data = testData,
  getRowClassName,
}: {
  data?: TestCluster[];
  getRowClassName?: (
    row: Row<UniversalTableFeatures, TestCluster>,
  ) => string | undefined;
}) => {
  const table = useUniversalTable({ data, columns });
  return (
    <UniversalTable
      table={table}
      data-testid="test-table"
      getRowClassName={getRowClassName}
    />
  );
};

const SortableTable = ({
  data = testData,
  initialSorting,
}: {
  data?: TestCluster[];
  initialSorting?: { id: string; desc: boolean }[];
}) => {
  const table = useUniversalTable({ data, columns, initialSorting });
  return <UniversalTable table={table} data-testid="test-table" />;
};

const SearchableTable = ({
  data = testData,
  pageSize,
}: {
  data?: TestCluster[];
  pageSize?: number;
}) => {
  const table = useUniversalTable({ data, columns, pageSize });
  return (
    <div>
      <TableSearch
        onValueChange={table.setGlobalFilter}
        placeholder="Search clusters..."
      />
      <UniversalTable table={table} data-testid="test-table" />
      <TablePagination table={table} itemLabel="clusters" />
    </div>
  );
};

const PaginatedTable = ({
  data = testData,
  pageSize = 2,
}: {
  data?: TestCluster[];
  pageSize?: number;
}) => {
  const table = useUniversalTable({ data, columns, pageSize });
  return (
    <div>
      <UniversalTable table={table} data-testid="test-table" />
      <TablePagination table={table} itemLabel="clusters" />
    </div>
  );
};

/** Seeds a page index the caller chooses, as a URL-restored page would. */
const TableAtPage = ({
  data = testData,
  pageSize = 2,
  pageIndex,
  manualPagination = false,
}: {
  data?: TestCluster[];
  pageSize?: number;
  pageIndex: number;
  manualPagination?: boolean;
}) => {
  const table = useUniversalTable({
    data,
    columns,
    pageSize,
    manualPagination,
    initialState: { pagination: { pageIndex, pageSize } },
  });
  return (
    <div>
      <UniversalTable table={table} data-testid="test-table" />
      <TablePagination table={table} itemLabel="clusters" />
      <div data-testid="page-index">{table.state.pagination.pageIndex}</div>
    </div>
  );
};

/**
 * Rows arrive after the first commit, the way a query's data does. The starting
 * page has to survive that first render, when the table has nothing in it yet.
 */
const LateDataTable = ({
  pageSize = 2,
  pageIndex,
}: {
  pageSize?: number;
  pageIndex: number;
}) => {
  const [data, setData] = React.useState<TestCluster[]>([]);
  React.useEffect(() => {
    setData(testData);
  }, []);
  const table = useUniversalTable({
    data,
    columns,
    pageSize,
    initialState: { pagination: { pageIndex, pageSize } },
  });
  return (
    <div>
      <UniversalTable table={table} data-testid="test-table" />
      <TablePagination table={table} itemLabel="clusters" />
      <div data-testid="page-index">{table.state.pagination.pageIndex}</div>
    </div>
  );
};

/** Panel with draft state of its own, so its lifetime is observable. */
const DraftFilterPanel = () => {
  const [draft, setDraft] = React.useState("");
  return (
    <input
      aria-label="draft"
      value={draft}
      onChange={(e) => setDraft(e.target.value)}
    />
  );
};

const filterableColumns = columnHelper.columns([
  columnHelper.accessor("name", {
    header: "Name",
    meta: { renderFilter: () => <DraftFilterPanel /> },
  }),
]);

const FilterableTable = () => {
  const table = useUniversalTable({
    data: testData,
    columns: filterableColumns,
  });
  return <UniversalTable table={table} data-testid="test-table" />;
};

const footerColumns = columnHelper.columns([
  columnHelper.accessor("name", { header: "Name", footer: "Total" }),
  columnHelper.accessor("replicas", {
    header: "Replicas",
    footer: ({ table }) =>
      table
        .getRowModel()
        .rows.reduce((sum, row) => sum + row.original.replicas, 0),
  }),
  columnHelper.accessor("size", { header: "Size" }),
]);

const FooterTable = () => {
  const table = useUniversalTable({ data: testData, columns: footerColumns });
  return (
    <UniversalTable
      table={table}
      data-testid="test-table"
      footerTestId="total-row"
    />
  );
};

const ClickableTable = ({
  data = testData,
  onClick,
}: {
  data?: TestCluster[];
  onClick: (row: TestCluster) => void;
}) => {
  const table = useUniversalTable({ data, columns });
  return (
    <UniversalTable
      table={table}
      data-testid="test-table"
      onRowClick={onClick}
    />
  );
};

const LoadingTable = () => {
  const table = useUniversalTable({ data: [], columns });
  return (
    <UniversalTable
      table={table}
      data-testid="test-table"
      isLoading
      skeletonRowCount={3}
    />
  );
};

interface TestAccount {
  name: string;
  cost: string;
  clusters?: TestAccount[];
}

/**
 * The caret's fallback accessible name, used when the table passes no
 * `expandLabel`. Shared by every group row, so lookups must be scoped to a
 * single row with `within`.
 */
const CARET_LABEL = "Display child rows";

/** The expand caret inside the group row labelled `groupName`. */
const caretFor = (groupName: string) => {
  const groupRow = screen.getByText(groupName).closest("tr");
  if (!groupRow) throw new Error(`no row found for "${groupName}"`);
  return within(groupRow).getByRole("button", { name: CARET_LABEL });
};

const groupedData: TestAccount[] = [
  {
    name: "account-a",
    cost: "$100",
    clusters: [
      { name: "cluster-a1", cost: "$60" },
      { name: "cluster-a2", cost: "$40" },
    ],
  },
  {
    name: "account-b",
    cost: "$50",
    clusters: [{ name: "cluster-b1", cost: "$50" }],
  },
  {
    name: "account-c",
    cost: "$25",
    clusters: [{ name: "cluster-c1", cost: "$25" }],
  },
];

const groupColumnHelper = createColumnHelper<
  UniversalTableFeatures,
  TestAccount
>();

const groupColumns = groupColumnHelper.columns([
  groupColumnHelper.accessor("name", { header: "Name" }),
  groupColumnHelper.accessor("cost", { header: "Cost" }),
]);

const GroupedTable = ({
  initialExpanded,
  onRowClick,
  pageSize,
  rowTestId,
  expandLabel,
}: {
  initialExpanded?: true;
  onRowClick?: (row: TestAccount) => void;
  pageSize?: number;
  rowTestId?: (
    row: Row<UniversalTableFeatures, TestAccount>,
  ) => string | undefined;
  expandLabel?: (
    row: Row<UniversalTableFeatures, TestAccount>,
  ) => string | undefined;
}) => {
  const table = useUniversalTable({
    data: groupedData,
    columns: groupColumns,
    getSubRows: (row) => row.clusters,
    initialExpanded,
    pageSize,
  });
  return (
    <div>
      <TableSearch
        onValueChange={table.setGlobalFilter}
        placeholder="Search accounts..."
      />
      <UniversalTable
        table={table}
        data-testid="test-table"
        onRowClick={onRowClick}
        rowTestId={rowTestId}
        expandLabel={expandLabel}
      />
      <TablePagination table={table} itemLabel="accounts" />
    </div>
  );
};

// Swaps `data` for an equal copy on demand, as a background refetch does.
const RefetchingGroupedTable = () => {
  const [data, setData] = React.useState(groupedData);
  const table = useUniversalTable({
    data,
    columns: groupColumns,
    getSubRows: (row) => row.clusters,
  });
  return (
    <div>
      <button onClick={() => setData([...groupedData])}>Refetch</button>
      <UniversalTable table={table} data-testid="test-table" />
    </div>
  );
};

describe("UniversalTable", () => {
  describe("Basic Rendering", () => {
    it("renders column headers", async () => {
      await renderComponent(<BasicTable />);

      expect(screen.getByText("Name")).toBeInTheDocument();
      expect(screen.getByText("Replicas")).toBeInTheDocument();
      expect(screen.getByText("Size")).toBeInTheDocument();
    });

    it("renders data rows", async () => {
      await renderComponent(<BasicTable />);

      expect(screen.getByText("analytics")).toBeInTheDocument();
      expect(screen.getByText("default")).toBeInTheDocument();
      expect(screen.getByText("prod")).toBeInTheDocument();
    });

    it("applies getRowClassName to the rows it matches", async () => {
      // `prod` is the only row with a null size.
      await renderComponent(
        <BasicTable
          getRowClassName={(row) =>
            row.original.size === null ? "no-size" : undefined
          }
        />,
      );

      const rowFor = (name: string) => screen.getByText(name).closest("tr");
      expect(rowFor("prod")).toHaveClass("no-size");
      expect(rowFor("analytics")).not.toHaveClass("no-size");
      // Chakra's own generated class has to survive alongside it, or `&.`
      // selectors in `rowSx` would not match.
      expect(rowFor("prod")?.className).toMatch(/\bcss-/);
    });
  });

  describe("Sorting", () => {
    it("sorts ascending on first header click", async () => {
      const user = userEvent.setup();
      await renderComponent(<SortableTable />);

      await user.click(screen.getByText("Name"));

      const rows = screen.getAllByRole("row");
      expect(rows[1]).toHaveTextContent("analytics");
      expect(rows[2]).toHaveTextContent("batch");
      expect(rows[3]).toHaveTextContent("default");
    });

    it("sorts descending on second header click", async () => {
      const user = userEvent.setup();
      await renderComponent(<SortableTable />);

      await user.click(screen.getByText("Name"));
      await user.click(screen.getByText("Name"));

      const rows = screen.getAllByRole("row");
      expect(rows[1]).toHaveTextContent("staging");
      expect(rows[2]).toHaveTextContent("prod");
    });

    it("applies initial sorting on mount", async () => {
      await renderComponent(
        <SortableTable initialSorting={[{ id: "replicas", desc: false }]} />,
      );

      const rows = screen.getAllByRole("row");
      expect(rows[1]).toHaveTextContent("default");
      expect(rows[rows.length - 1]).toHaveTextContent("prod");
    });
  });

  describe("Global Filtering", () => {
    it("filters rows by search text", async () => {
      const user = userEvent.setup();
      await renderComponent(<SearchableTable />);

      await user.type(
        screen.getByPlaceholderText("Search clusters..."),
        "analytics",
      );

      await waitFor(() => {
        expect(screen.getByText("analytics")).toBeInTheDocument();
        expect(screen.queryByText("default")).not.toBeInTheDocument();
        expect(screen.queryByText("prod")).not.toBeInTheDocument();
      });
    });

    it("clears search via the clear button", async () => {
      const user = userEvent.setup();
      await renderComponent(<SearchableTable />);

      await user.type(
        screen.getByPlaceholderText("Search clusters..."),
        "analytics",
      );

      await waitFor(() => {
        expect(screen.queryByText("default")).not.toBeInTheDocument();
      });

      await user.click(screen.getByLabelText("Clear search"));

      await waitFor(() => {
        expect(screen.getByText("analytics")).toBeInTheDocument();
        expect(screen.getByText("default")).toBeInTheDocument();
      });
    });
  });

  describe("Pagination", () => {
    it("paginates results and renders count text", async () => {
      await renderComponent(<PaginatedTable pageSize={2} />);

      const rows = screen.getAllByRole("row");
      expect(rows).toHaveLength(3); // 1 header + 2 data
      expect(screen.getByText(/Showing 1-2 of 5 clusters/)).toBeInTheDocument();
      expect(screen.getByText("page 1 of 3")).toBeInTheDocument();
    });

    it("navigates between pages with next/previous buttons", async () => {
      const user = userEvent.setup();
      await renderComponent(<PaginatedTable pageSize={2} />);

      await user.click(screen.getByLabelText("Next page"));
      expect(screen.getByText("page 2 of 3")).toBeInTheDocument();
      expect(screen.getByText(/Showing 3-4 of 5/)).toBeInTheDocument();

      await user.click(screen.getByLabelText("Previous page"));
      expect(screen.getByText("page 1 of 3")).toBeInTheDocument();
    });

    it("disables previous button on first page", async () => {
      await renderComponent(<PaginatedTable pageSize={2} />);

      expect(screen.getByLabelText("Previous page")).toBeDisabled();
    });

    it("disables next button on last page", async () => {
      const user = userEvent.setup();
      await renderComponent(<PaginatedTable pageSize={2} />);

      await user.click(screen.getByLabelText("Next page"));
      await user.click(screen.getByLabelText("Next page"));

      expect(screen.getByLabelText("Next page")).toBeDisabled();
    });

    it("hides pagination when data fits on one page", async () => {
      await renderComponent(<PaginatedTable pageSize={10} />);

      expect(screen.queryByLabelText("Next page")).not.toBeInTheDocument();
      expect(screen.queryByLabelText("Previous page")).not.toBeInTheDocument();
    });

    it("resets to the first page when the search filter changes", async () => {
      const user = userEvent.setup();
      await renderComponent(<SearchableTable pageSize={2} />);

      await user.click(screen.getByLabelText("Next page"));
      await user.click(screen.getByLabelText("Next page"));
      expect(screen.getByText("page 3 of 3")).toBeInTheDocument();

      // "a" matches analytics, default, staging, batch: 4 rows, 2 pages.
      await user.type(screen.getByPlaceholderText("Search clusters..."), "a");

      await waitFor(() => {
        expect(
          screen.getByText(/Showing 1-2 of 4 clusters/),
        ).toBeInTheDocument();
      });
      expect(screen.getByText("page 1 of 2")).toBeInTheDocument();
    });

    // A page index outlives the rows it was valid for whenever it comes from
    // outside the table: a bookmarked URL, a link shared into a smaller
    // environment. Slicing from it would render a header with no rows, and
    // `TablePagination` hides itself at one page, so nothing would be left to
    // page back with.
    it("clamps a starting page past the last page", async () => {
      await renderComponent(<TableAtPage pageIndex={9} pageSize={2} />);

      expect(screen.getByTestId("page-index")).toHaveTextContent("2");
      expect(screen.getByText("page 3 of 3")).toBeInTheDocument();
      expect(screen.getAllByRole("row")).toHaveLength(2); // 1 header + 1 data
    });

    it("clamps to the only page when everything fits on it", async () => {
      await renderComponent(<TableAtPage pageIndex={4} pageSize={10} />);

      expect(screen.getByTestId("page-index")).toHaveTextContent("0");
      expect(screen.getAllByRole("row")).toHaveLength(6); // 1 header + 5 data
    });

    it("leaves a valid starting page alone", async () => {
      await renderComponent(<TableAtPage pageIndex={1} pageSize={2} />);

      expect(screen.getByTestId("page-index")).toHaveTextContent("1");
      expect(screen.getByText("page 2 of 3")).toBeInTheDocument();
    });

    it("keeps the starting page when the rows arrive after the first render", async () => {
      await renderComponent(<LateDataTable pageIndex={2} pageSize={2} />);

      // 5 rows over 3 pages, so page 3 is valid once the data lands. Clamping
      // against the empty first render would have dropped the user to page 1
      // before the rows that justify page 3 existed.
      await waitFor(() =>
        expect(screen.getByTestId("page-index")).toHaveTextContent("2"),
      );
      expect(screen.getByText("page 3 of 3")).toBeInTheDocument();
    });

    it("leaves the page alone when the table has no rows", async () => {
      await renderComponent(
        <TableAtPage data={[]} pageIndex={2} pageSize={2} />,
      );

      // No rows means no page count to judge the index against. A table with
      // nothing in it shows nothing on any page, so holding the index costs
      // nothing and keeps it for when rows appear.
      expect(screen.getByTestId("page-index")).toHaveTextContent("2");
    });

    it("leaves the page alone under manual pagination", async () => {
      // The page count belongs to the caller there, and TanStack reports -1
      // for "not known yet", which must not read as "no pages".
      await renderComponent(
        <TableAtPage pageIndex={3} pageSize={2} manualPagination />,
      );

      expect(screen.getByTestId("page-index")).toHaveTextContent("3");
    });
  });

  describe("Column filter panel", () => {
    const openFilter = (user: ReturnType<typeof userEvent.setup>) =>
      user.click(screen.getByRole("button", { name: "Filter name" }));

    it("starts a panel fresh on each open", async () => {
      const user = userEvent.setup();
      await renderComponent(<FilterableTable />);

      await openFilter(user);
      await user.type(await screen.findByLabelText("draft"), "abandoned");
      await openFilter(user);

      // A panel that survived its popover would still be holding an edit the
      // user typed and walked away from, which then contradicts the filter
      // actually in force.
      await openFilter(user);
      expect(await screen.findByLabelText("draft")).toHaveValue("");
    });

    it("keeps the panel out of reach while closed", async () => {
      await renderComponent(<FilterableTable />);

      expect(screen.queryByLabelText("draft")).not.toBeInTheDocument();
    });
  });

  describe("Row Click", () => {
    it("calls onRowClick with the row's data", async () => {
      const onClick = vi.fn();
      const user = userEvent.setup();
      await renderComponent(<ClickableTable onClick={onClick} />);

      await user.click(screen.getByText("analytics"));

      expect(onClick).toHaveBeenCalledWith(
        expect.objectContaining({ id: "1", name: "analytics" }),
      );
    });
  });

  describe("Loading State", () => {
    it("renders skeleton rows when isLoading is true", async () => {
      await renderComponent(<LoadingTable />);

      expect(screen.getAllByRole("row")).toHaveLength(4); // 1 header + 3 skeletons
    });
  });

  describe("Footer", () => {
    it("renders footer cells when columns define footers", async () => {
      await renderComponent(<FooterTable />);

      expect(screen.getByText("Total")).toBeInTheDocument();
      expect(screen.getByText("9")).toBeInTheDocument(); // sum of replicas

      // The footerless "size" column still renders an (empty) footer cell,
      // and footerTestId targets the footer row.
      const tfootRow = screen.getByTestId("total-row");
      expect(within(tfootRow).getAllByRole("cell")).toHaveLength(3);
    });

    it("omits the footer when no column defines one", async () => {
      await renderComponent(<BasicTable />);

      // thead + tbody only, no tfoot
      expect(screen.getAllByRole("rowgroup")).toHaveLength(2);
    });
  });

  describe("Row Test IDs", () => {
    it("applies rowTestId to group and leaf rows", async () => {
      await renderComponent(
        <GroupedTable
          initialExpanded
          rowTestId={(row) =>
            row.getCanExpand() ? "account-row" : "cluster-row"
          }
        />,
      );

      expect(screen.getAllByTestId("account-row")).toHaveLength(3);
      expect(screen.getAllByTestId("cluster-row")).toHaveLength(4);
    });
  });

  describe("Caret column", () => {
    // The caret sits in its own leading column so that a child row's cells line
    // up with its parent's instead of being pushed over by indentation.
    const cellTextsOfRow = (label: string) => {
      const row = screen.getByText(label).closest("tr");
      if (!row) throw new Error(`no row for "${label}"`);
      return within(row)
        .getAllByRole("cell")
        .map((cell) => cell.textContent);
    };

    it("is absent from tables without getSubRows", async () => {
      await renderComponent(<BasicTable />);

      // Three columns declared, three header cells rendered.
      expect(screen.getAllByRole("columnheader")).toHaveLength(columns.length);
      expect(cellTextsOfRow("analytics")).toHaveLength(columns.length);
    });

    it("adds one leading column to grouped tables", async () => {
      await renderComponent(<GroupedTable initialExpanded />);

      expect(screen.getAllByRole("columnheader")).toHaveLength(
        groupColumns.length + 1,
      );
    });

    it("holds the caret on group rows and stays empty on child rows", async () => {
      await renderComponent(<GroupedTable initialExpanded />);

      const groupCells = cellTextsOfRow("account-a");
      const childCells = cellTextsOfRow("cluster-a1");

      // Same cell count, so every column aligns across the two tiers.
      expect(childCells).toHaveLength(groupCells.length);
      // The caret is a button, contributing no text of its own.
      expect(childCells[0]).toBe("");
      expect(
        within(
          screen.getByText("account-a").closest("tr") as HTMLElement,
        ).getAllByRole("cell")[0],
      ).toContainElement(caretFor("account-a"));
    });
  });

  describe("Group Rows", () => {
    it("renders groups collapsed by default", async () => {
      await renderComponent(<GroupedTable />);

      expect(screen.getByText("account-a")).toBeInTheDocument();
      expect(screen.queryByText("cluster-a1")).not.toBeInTheDocument();
      expect(caretFor("account-a")).toHaveAttribute("aria-expanded", "false");
    });

    it("expands all groups with initialExpanded", async () => {
      await renderComponent(<GroupedTable initialExpanded />);

      expect(screen.getByText("cluster-a1")).toBeInTheDocument();
      expect(screen.getByText("cluster-b1")).toBeInTheDocument();
    });

    it("toggles children on group row click", async () => {
      const user = userEvent.setup();
      await renderComponent(<GroupedTable />);

      await user.click(screen.getByText("account-a"));
      expect(screen.getByText("cluster-a1")).toBeInTheDocument();
      expect(screen.getByText("cluster-a2")).toBeInTheDocument();
      expect(caretFor("account-a")).toHaveAttribute("aria-expanded", "true");

      await user.click(screen.getByText("account-a"));
      expect(screen.queryByText("cluster-a1")).not.toBeInTheDocument();
    });

    it("keeps an opened group open when the data is replaced", async () => {
      const user = userEvent.setup();
      await renderComponent(<RefetchingGroupedTable />);

      await user.click(screen.getByText("account-a"));
      await user.click(screen.getByText("Refetch"));
      // A second replacement: TanStack skips its auto-reset on the first run.
      await user.click(screen.getByText("Refetch"));

      expect(screen.getByText("cluster-a1")).toBeInTheDocument();
      expect(caretFor("account-a")).toHaveAttribute("aria-expanded", "true");
    });

    // The caret and the row it sits in both toggle expansion. The caret must
    // stop the click from reaching the row, or the two cancel out.
    it("toggles children on caret click", async () => {
      const user = userEvent.setup();
      await renderComponent(<GroupedTable />);

      await user.click(caretFor("account-a"));
      expect(screen.getByText("cluster-a1")).toBeInTheDocument();

      await user.click(caretFor("account-a"));
      expect(screen.queryByText("cluster-a1")).not.toBeInTheDocument();
    });

    it("toggles children with the keyboard", async () => {
      const user = userEvent.setup();
      await renderComponent(<GroupedTable />);

      caretFor("account-a").focus();
      await user.keyboard("{Enter}");

      expect(screen.getByText("cluster-a1")).toBeInTheDocument();
    });

    it("reaches every caret by tabbing", async () => {
      const user = userEvent.setup();
      await renderComponent(<GroupedTable />);

      // The search box sits ahead of the table, so the carets follow it in
      // document order, one tab stop per group row.
      await user.tab();
      expect(screen.getByLabelText("Search accounts...")).toHaveFocus();

      await user.tab();
      expect(caretFor("account-a")).toHaveFocus();

      await user.tab();
      expect(caretFor("account-b")).toHaveFocus();

      await user.tab();
      expect(caretFor("account-c")).toHaveFocus();
    });

    it("toggles the focused caret with Enter", async () => {
      const user = userEvent.setup();
      await renderComponent(<GroupedTable />);

      await user.tab();
      await user.tab();
      expect(caretFor("account-a")).toHaveFocus();

      await user.keyboard("{Enter}");
      expect(caretFor("account-a")).toHaveAttribute("aria-expanded", "true");
      expect(screen.getByText("cluster-a1")).toBeInTheDocument();

      // Expanding inserts child rows, and the caret must survive that rerender
      // as the focused element for a second Enter to reach it.
      expect(caretFor("account-a")).toHaveFocus();

      await user.keyboard("{Enter}");
      expect(caretFor("account-a")).toHaveAttribute("aria-expanded", "false");
      expect(screen.queryByText("cluster-a1")).not.toBeInTheDocument();
    });

    it("names each caret with expandLabel", async () => {
      await renderComponent(
        <GroupedTable
          expandLabel={(row) => `Show clusters of ${row.original.name}`}
        />,
      );

      expect(
        screen.getByRole("button", { name: "Show clusters of account-a" }),
      ).toBeInTheDocument();
      expect(
        screen.queryByRole("button", { name: CARET_LABEL }),
      ).not.toBeInTheDocument();
    });

    it("fires onRowClick for child rows but not group rows", async () => {
      const onClick = vi.fn();
      const user = userEvent.setup();
      await renderComponent(
        <GroupedTable initialExpanded onRowClick={onClick} />,
      );

      await user.click(screen.getByText("account-a"));
      expect(onClick).not.toHaveBeenCalled();

      await user.click(screen.getByText("cluster-b1"));
      expect(onClick).toHaveBeenCalledWith(
        expect.objectContaining({ name: "cluster-b1" }),
      );
    });

    it("keeps a group visible when only a child matches the search", async () => {
      const user = userEvent.setup();
      await renderComponent(<GroupedTable initialExpanded />);

      await user.type(
        screen.getByPlaceholderText("Search accounts..."),
        "cluster-a2",
      );

      await waitFor(() => {
        expect(screen.queryByText("account-b")).not.toBeInTheDocument();
      });
      expect(screen.getByText("account-a")).toBeInTheDocument();
      expect(screen.getByText("cluster-a2")).toBeInTheDocument();
      expect(screen.queryByText("cluster-a1")).not.toBeInTheDocument();
    });

    it("paginates by group rows, keeping children on the parent's page", async () => {
      await renderComponent(<GroupedTable initialExpanded pageSize={2} />);

      expect(screen.getByText("account-a")).toBeInTheDocument();
      expect(screen.getByText("cluster-a1")).toBeInTheDocument();
      expect(screen.getByText("account-b")).toBeInTheDocument();
      expect(screen.getByText("cluster-b1")).toBeInTheDocument();
      expect(screen.queryByText("account-c")).not.toBeInTheDocument();
      expect(screen.getByText(/Showing 1-2 of 3 accounts/)).toBeInTheDocument();
    });
  });
});
