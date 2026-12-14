// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import {
  Box,
  Button,
  Checkbox,
  HStack,
  Input,
  NumberInput,
  NumberInputField,
  Select,
  Text,
  useTheme,
  VStack,
} from "@chakra-ui/react";
import { Column, RowData } from "@tanstack/react-table";
import React from "react";

import {
  MAINTAINED_OBJECT_LIST_TYPES,
  MaintainedObjectListType,
} from "~/api/materialize/maintained-objects/constants";
import { UniversalTableFeatures } from "~/components/Table/tableFeatures";
import { MaterializeTheme } from "~/theme";
import { DurationUnit, fromSeconds, toSeconds } from "~/utils/format";

import { STATUS_FILTER_BUCKETS, STATUS_FILTER_LABELS } from "./filters";
import { MaintainedObjectListItem } from "./queries";

type AnyColumn = Column<
  UniversalTableFeatures,
  MaintainedObjectListItem,
  unknown
>;

interface FilterCheckboxRowProps {
  isChecked: boolean;
  onChange: () => void;
  children: React.ReactNode;
}

const FilterCheckboxRow = ({
  isChecked,
  onChange,
  children,
}: FilterCheckboxRowProps) => {
  const { colors } = useTheme<MaterializeTheme>();
  return (
    <Checkbox
      width="100%"
      px="4"
      py="1"
      spacing="0"
      display="flex"
      flexDir="row-reverse"
      justifyContent="space-between"
      alignItems="center"
      _hover={{ bg: colors.background.secondary }}
      isChecked={isChecked}
      onChange={onChange}
    >
      {children}
    </Checkbox>
  );
};

export interface MultiSelectFilterPanelProps<
  T extends string,
  TData extends RowData = MaintainedObjectListItem,
> {
  /** Any table's column. The panel reads and writes only its filter value. */
  column: Column<UniversalTableFeatures, TData, unknown>;
  items: readonly T[];
  getLabel?: (item: T) => React.ReactNode;
  /** What the search matches an item by. Defaults to the item itself. */
  getSearchText?: (item: T) => string;
  searchable?: boolean;
  searchPlaceholder?: string;
  emptyMessage?: string;
}

/**
 * Multi-select filter for a TanStack column whose filter value is a `T[]`.
 * An empty selection clears the column filter.
 */
export const MultiSelectFilterPanel = <
  T extends string,
  TData extends RowData = MaintainedObjectListItem,
>({
  column,
  items,
  getLabel,
  getSearchText,
  searchable = false,
  searchPlaceholder = "Search...",
  emptyMessage = "No results",
}: MultiSelectFilterPanelProps<T, TData>) => {
  const { colors } = useTheme<MaterializeTheme>();
  const selected = (column.getFilterValue() as T[] | undefined) ?? [];
  const [search, setSearch] = React.useState("");

  const visibleItems = React.useMemo(() => {
    if (!searchable || !search) return items;
    const q = search.toLowerCase();
    return items.filter((item) =>
      (getSearchText?.(item) ?? item).toLowerCase().includes(q),
    );
  }, [getSearchText, items, search, searchable]);

  const toggle = (item: T) => {
    const next = selected.includes(item)
      ? selected.filter((x) => x !== item)
      : [...selected, item];
    column.setFilterValue(next.length ? next : undefined);
  };

  return (
    <VStack
      alignItems="stretch"
      px={searchable ? "4" : "0"}
      py={searchable ? "3" : "2"}
      spacing="2"
    >
      {searchable && (
        <Input
          size="sm"
          placeholder={searchPlaceholder}
          value={search}
          onChange={(e) => setSearch(e.target.value)}
          autoFocus
        />
      )}
      <Box maxHeight={searchable ? "220px" : undefined} overflowY="auto">
        {visibleItems.length === 0 ? (
          <Text
            textStyle="text-ui-reg"
            color={colors.foreground.secondary}
            p="2"
          >
            {emptyMessage}
          </Text>
        ) : (
          <VStack alignItems="stretch" gap={0}>
            {visibleItems.map((item) => (
              <FilterCheckboxRow
                key={item}
                isChecked={selected.includes(item)}
                onChange={() => toggle(item)}
              >
                <Text textStyle="text-ui-reg" noOfLines={1} mr={4}>
                  {getLabel ? getLabel(item) : item}
                </Text>
              </FilterCheckboxRow>
            ))}
          </VStack>
        )}
      </Box>
    </VStack>
  );
};

export const ClusterFilterPanel = ({
  column,
  clusters,
}: {
  column: AnyColumn;
  clusters: string[];
}) => (
  <MultiSelectFilterPanel
    column={column}
    items={clusters}
    searchable
    searchPlaceholder="Search clusters..."
    emptyMessage="No clusters match"
  />
);

export const ObjectTypeFilterPanel = ({ column }: { column: AnyColumn }) => (
  <MultiSelectFilterPanel<MaintainedObjectListType>
    column={column}
    items={MAINTAINED_OBJECT_LIST_TYPES}
  />
);

export const StatusFilterPanel = ({ column }: { column: AnyColumn }) => (
  <MultiSelectFilterPanel<string>
    column={column}
    items={STATUS_FILTER_BUCKETS}
    getLabel={(b) => STATUS_FILTER_LABELS[b]}
  />
);

export const FreshnessFilterPanel = ({ column }: { column: AnyColumn }) => {
  const { colors } = useTheme<MaterializeTheme>();
  const filterValue = column.getFilterValue() as number | undefined;
  const initial = filterValue ? fromSeconds(filterValue) : null;

  const [amount, setAmount] = React.useState(
    initial ? String(initial.amount) : "",
  );
  const [unit, setUnit] = React.useState<DurationUnit>(
    initial?.unit ?? "seconds",
  );

  const apply = () => {
    const n = parseFloat(amount);
    column.setFilterValue(n > 0 ? toSeconds(n, unit) : undefined);
  };

  const clearFilter = () => {
    setAmount("");
    column.setFilterValue(undefined);
  };

  return (
    <VStack alignItems="stretch" spacing={0}>
      <HStack spacing={2} px={4} py={3}>
        <Text textStyle="text-ui-reg" color={colors.foreground.secondary}>
          pMAX ≥
        </Text>
        <NumberInput
          size="sm"
          value={amount}
          min={1}
          focusBorderColor={colors.accent.brightPurple}
          onChange={(next) => setAmount(next)}
          maxW="20"
        >
          <NumberInputField
            placeholder="0"
            onKeyDown={(e) => {
              if (e.key === "Enter") apply();
            }}
          />
        </NumberInput>
        <Select
          size="sm"
          value={unit}
          focusBorderColor={colors.accent.brightPurple}
          onChange={(e) => setUnit(e.target.value as DurationUnit)}
          maxW="32"
        >
          <option value="seconds">seconds</option>
          <option value="minutes">minutes</option>
          <option value="hours">hours</option>
        </Select>
      </HStack>
      <HStack
        borderTopWidth="1px"
        borderColor={colors.border.secondary}
        justifyContent="space-between"
        py={2}
        px={4}
      >
        <Button
          size="sm"
          variant="secondary"
          transition="none"
          isDisabled={filterValue === undefined && amount === ""}
          onClick={clearFilter}
        >
          Clear
        </Button>
        <Button size="sm" variant="primary" transition="none" onClick={apply}>
          Apply
        </Button>
      </HStack>
    </VStack>
  );
};
