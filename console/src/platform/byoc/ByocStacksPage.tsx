// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { Box, Button, HStack, Text, useTheme, VStack } from "@chakra-ui/react";
import { createColumnHelper } from "@tanstack/react-table";
import React, { useMemo } from "react";
import { Link } from "react-router-dom";

import { ByocStack } from "~/api/cloudGlobalApi";
import ErrorBox from "~/components/ErrorBox";
import { sortingFunctions } from "~/components/Table/tableColumnBuilders";
import { TablePagination } from "~/components/Table/TablePagination";
import { UniversalTable } from "~/components/Table/UniversalTable";
import { useUniversalTable } from "~/components/Table/useUniversalTable";
import TextLink from "~/components/TextLink";
import { useNow } from "~/hooks/useNow";
import { GlobeIcon } from "~/icons";
import {
  MainContentContainer,
  PageHeader,
  PageHeading,
} from "~/layouts/BaseLayout";
import {
  EmptyListHeader,
  EmptyListHeaderContents,
  EmptyListWrapper,
  IconBox,
} from "~/layouts/listPageComponents";
import {
  BYOC_NEW_STACK_PATH,
  byocStackGrantPath,
  byocStackPath,
} from "~/platform/routeHelpers";
import { MaterializeTheme } from "~/theme";
import { DATE_FORMAT, formatDate } from "~/utils/dateFormat";

import { ByocStackStatusPill } from "./ByocStatusPill";
import { useByocStacks } from "./queries";
import {
  ByocStackStatus,
  deriveByocStackStatus,
  stackLocation,
  STATUS_CLOCK_MS,
} from "./setupStatus";

type ByocStackRow = ByocStack & { status: ByocStackStatus };

const NameCell = ({ stack }: { stack: ByocStack }) => {
  const { colors } = useTheme<MaterializeTheme>();
  return (
    <VStack spacing="0" align="start" py="1">
      <TextLink
        as={Link}
        to={byocStackPath(stack.name)}
        textStyle="text-ui-med"
      >
        {stack.displayName ?? stack.name}
      </TextLink>
      {stack.displayName && (
        <Text textStyle="text-small" color={colors.foreground.secondary}>
          {stack.name}
        </Text>
      )}
    </VStack>
  );
};

const columnHelper = createColumnHelper<ByocStackRow>();

const columns = [
  columnHelper.accessor((stack) => stack.displayName ?? stack.name, {
    id: "name",
    header: "Name",
    sortingFn: "alphanumeric",
    cell: (info) => <NameCell stack={info.row.original} />,
  }),
  columnHelper.accessor((stack) => stackLocation(stack).cloud, {
    id: "cloud",
    header: "Cloud",
  }),
  columnHelper.accessor("region", { header: "Region" }),
  columnHelper.accessor("status", {
    header: "Status",
    // The statuses have no meaningful order.
    enableSorting: false,
    cell: (info) => {
      const status = info.getValue();
      return (
        <HStack spacing="3">
          <ByocStackStatusPill status={status} />
          {status === "awaitingGrant" && (
            <TextLink
              as={Link}
              to={byocStackGrantPath(info.row.original.name)}
              textStyle="text-small"
            >
              Continue setup
            </TextLink>
          )}
        </HStack>
      );
    },
  }),
  columnHelper.accessor("createdAt", {
    header: "Created",
    sortingFn: sortingFunctions.nullsLast,
    cell: (info) => {
      const createdAt = info.getValue();
      return createdAt ? formatDate(new Date(createdAt), DATE_FORMAT) : "-";
    },
  }),
];

const ByocStacksEmptyState = () => (
  <EmptyListWrapper>
    <EmptyListHeader>
      <IconBox type="Empty">
        <GlobeIcon />
      </IconBox>
      <EmptyListHeaderContents
        title="No stacks yet"
        helpText="Stacks you set up in your own cloud account appear here."
      />
    </EmptyListHeader>
  </EmptyListWrapper>
);

const ByocStacksList = () => {
  const { data: stacks, isPending, isError } = useByocStacks();
  const now = useNow(STATUS_CLOCK_MS);
  const rows = useMemo(
    () =>
      (stacks ?? []).map((stack) => ({
        ...stack,
        status: deriveByocStackStatus(stack, new Date(now)),
      })),
    [stacks, now],
  );
  const table = useUniversalTable({
    data: rows,
    columns,
    initialSorting: [{ id: "createdAt", desc: true }],
  });

  if (isError) {
    return <ErrorBox message="There was an error loading your stacks." />;
  }
  if (stacks?.length === 0) return <ByocStacksEmptyState />;

  return (
    <Box overflowX="auto" width="100%">
      <UniversalTable
        table={table}
        variant="standalone"
        isLoading={isPending}
        data-testid="byoc-stacks-table"
      />
      <TablePagination table={table} itemLabel="stacks" />
    </Box>
  );
};

export const ByocStacksPage = () => {
  return (
    <MainContentContainer>
      <PageHeader boxProps={{ mb: "4" }}>
        <PageHeading>Bring Your Own Cloud</PageHeading>
        <Button as={Link} to={BYOC_NEW_STACK_PATH} variant="primary" size="sm">
          Create stack
        </Button>
      </PageHeader>
      <ByocStacksList />
    </MainContentContainer>
  );
};
