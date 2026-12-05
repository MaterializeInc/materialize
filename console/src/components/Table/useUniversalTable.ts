// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import {
  ColumnFiltersState,
  ExpandedState,
  OnChangeFn,
  PaginationState,
  RowData,
  SortingState,
  TableOptions,
  useTable,
} from "@tanstack/react-table";
import React from "react";

import {
  UniversalTableFeatures,
  universalTableFeatures,
} from "./tableFeatures";

const DEFAULT_PAGE_SIZE = 25;

/**
 * Thin wrapper around TanStack's `useTable` with sensible defaults
 * for sorting, filtering, and pagination row models. Pass any TanStack
 * option directly; this hook does not introduce custom `enable*`
 * wrapper props.
 *
 * @see https://tanstack.com/table/latest/docs/api/core/table
 */
export const useUniversalTable = <TData extends RowData>(
  options: Omit<TableOptions<UniversalTableFeatures, TData>, "features"> & {
    /** Convenience shorthand for `initialState.sorting`. */
    initialSorting?: SortingState;
    /** Convenience shorthand for `initialState.pagination.pageSize`. Defaults to 25. */
    pageSize?: number;
    /**
     * Convenience shorthand for `initialState.expanded`. Only meaningful for
     * group tables, i.e. when `getSubRows` is also passed. `true` expands
     * every group.
     */
    initialExpanded?: ExpandedState;
  },
) => {
  const {
    initialSorting,
    pageSize = DEFAULT_PAGE_SIZE,
    initialExpanded,
    ...tableOptions
  } = options;

  const [sorting, setSorting] = React.useState<SortingState>(
    initialSorting ?? [],
  );
  const [globalFilter, setGlobalFilter] = React.useState<string>(
    (tableOptions.initialState?.globalFilter as string) ?? "",
  );
  const [columnFilters, setColumnFilters] = React.useState<ColumnFiltersState>(
    tableOptions.initialState?.columnFilters ?? [],
  );
  const [pagination, setPagination] = React.useState<PaginationState>({
    pageIndex: tableOptions.initialState?.pagination?.pageIndex ?? 0,
    pageSize,
  });
  const [expanded, setExpanded] = React.useState<ExpandedState>(
    initialExpanded ?? {},
  );

  const onPaginationChange = tableOptions.onPaginationChange ?? setPagination;
  // With autoResetPageIndex off (see below), TanStack no longer resets the
  // page when a filter changes, which can strand the user on a page past the
  // end of the filtered results. Reset explicitly for both filter kinds.
  const resetPageIndex = () =>
    onPaginationChange((prev) =>
      prev.pageIndex === 0 ? prev : { ...prev, pageIndex: 0 },
    );
  const onGlobalFilterChange: OnChangeFn<string> = (updater) => {
    (tableOptions.onGlobalFilterChange ?? setGlobalFilter)(updater);
    resetPageIndex();
  };
  const onColumnFiltersChange: OnChangeFn<ColumnFiltersState> = (updater) => {
    (tableOptions.onColumnFiltersChange ?? setColumnFilters)(updater);
    resetPageIndex();
  };

  const table = useTable({
    ...tableOptions,
    features: universalTableFeatures,
    globalFilterFn: tableOptions.globalFilterFn ?? "includesString",
    state: {
      sorting,
      globalFilter,
      columnFilters,
      pagination,
      expanded,
      ...tableOptions.state,
    },
    onSortingChange: tableOptions.onSortingChange ?? setSorting,
    onGlobalFilterChange,
    onColumnFiltersChange,
    onPaginationChange,
    onExpandedChange: tableOptions.onExpandedChange ?? setExpanded,
    // Background data refreshes (e.g., react-query polls) shouldn't snap
    // the user back to page 1. Auto-reset only fires when the user
    // explicitly changes filters/sorts via TanStack's defaults.
    autoResetPageIndex: tableOptions.autoResetPageIndex ?? false,
    // TanStack would otherwise reset `expanded` whenever `data` is replaced,
    // collapsing every group the user opened on each background refresh.
    autoResetExpanded: tableOptions.autoResetExpanded ?? false,
    // Shift-clicking a row checkbox toggles that row alone. TanStack's default
    // selects the whole range from the previously toggled row.
    enableRowRangeSelection: tableOptions.enableRowRangeSelection ?? false,
    // Page size counts group rows only. `false` defers child-row expansion
    // to the pagination model so children render on their parent's page.
    // With manualPagination that model is bypassed entirely, so expansion
    // must happen in the expanded row model instead (`true`).
    paginateExpandedRows:
      tableOptions.paginateExpandedRows ??
      Boolean(tableOptions.manualPagination),
    // Group tables filter from leaf rows: a matching child keeps its parent
    // group visible instead of the whole group being dropped. Scoped to
    // getSubRows tables since leaf filtering re-allocates every row.
    filterFromLeafRows:
      tableOptions.filterFromLeafRows ?? Boolean(tableOptions.getSubRows),
  });

  // TanStack slices the visible page straight from the stored page index, and
  // auto-reset is off (see above), so an index can outlive the rows it was
  // valid for: a page restored from a URL, a data set that shrank, a filter
  // that narrowed. What renders then is a header with no rows beneath it, and
  // `TablePagination` hides itself once there is only one page, so no control
  // is left to page back with. Clamp to the last page that exists.
  //
  // A layout effect rather than an effect: this runs before the browser paints,
  // so the page that never existed is not shown on the way to the one that
  // does.
  //
  // A count of zero means the table has no rows to place the index against, not
  // that the index is wrong: data that has not arrived yet, or a filter that
  // currently matches nothing. Clamping then would throw away a page restored
  // from a URL before the rows that justify it exist. Leaving it alone costs
  // nothing, since a table with no rows shows no rows on any page, and the
  // clamp runs again once there is a count to judge against.
  //
  // NOTE: skipped under `manualPagination`, where the page count comes from the
  // caller and -1 means "not known yet" rather than "no pages".
  const pageCount = table.getPageCount();
  const { pageIndex } = table.state.pagination;
  React.useLayoutEffect(() => {
    if (tableOptions.manualPagination || pageCount < 1) return;
    if (pageIndex > pageCount - 1) {
      table.setPageIndex(pageCount - 1);
    }
  }, [table, tableOptions.manualPagination, pageCount, pageIndex]);

  return table;
};

/**
 * Parses sort, page, and search from a URL search string into initial state
 * for `useUniversalTable`. See `console/doc/guide-tanstack-table.md` for the
 * full URL-sync pattern (read on mount, write on change).
 *
 * URL format: `?sort=<columnId>&dir=asc|desc&page=<1-based>&q=<search>`
 */
export const getInitialTableState = (search: string) => {
  const params = new URLSearchParams(search);
  const sort = params.get("sort");
  const page = params.get("page");
  const parsedPage = page ? parseInt(page, 10) : NaN;
  return {
    sorting: sort
      ? ([{ id: sort, desc: params.get("dir") === "desc" }] as SortingState)
      : undefined,
    pageIndex: Number.isFinite(parsedPage)
      ? Math.max(0, parsedPage - 1)
      : undefined,
    globalFilter: params.get("q") ?? undefined,
  };
};
