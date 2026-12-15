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
import React from "react";
import { Link } from "react-router-dom";

import { ByocStack } from "~/api/cloudGlobalApi";
import ErrorBox from "~/components/ErrorBox";
import StatusPill, { StatusPillProps } from "~/components/StatusPill";
import { sortingFunctions } from "~/components/Table/tableColumnBuilders";
import { TablePagination } from "~/components/Table/TablePagination";
import { UniversalTable } from "~/components/Table/UniversalTable";
import { useUniversalTable } from "~/components/Table/useUniversalTable";
import TextLink from "~/components/TextLink";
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
} from "~/platform/routeHelpers";
import { MaterializeTheme } from "~/theme";
import { DATE_FORMAT, formatDate } from "~/utils/dateFormat";

import { useByocStacks } from "./queries";
import { ByocStackStatus, deriveByocStackStatus } from "./setupStatus";

const STATUS_PILLS: Record<
  ByocStackStatus,
  { label: string; colorScheme: StatusPillProps["colorScheme"] }
> = {
  awaitingGrant: {
    label: "Waiting for access grant",
    colorScheme: "lightBlue",
  },
  provisioning: { label: "Provisioning", colorScheme: "blue" },
  slow: { label: "Taking longer than expected", colorScheme: "yellow" },
  updating: { label: "Updating", colorScheme: "blue" },
  retrying: { label: "Retrying", colorScheme: "yellow" },
  ready: { label: "Ready", colorScheme: "green" },
  deleting: { label: "Deleting", colorScheme: "gray" },
  unknown: { label: "Unknown", colorScheme: "gray" },
};

const NameCell = ({ stack }: { stack: ByocStack }) => {
  const { colors } = useTheme<MaterializeTheme>();
  return (
    <VStack spacing="0" align="start" py="1">
      <Text textStyle="text-ui-med">{stack.displayName ?? stack.name}</Text>
      {stack.displayName && (
        <Text textStyle="text-small" color={colors.foreground.secondary}>
          {stack.name}
        </Text>
      )}
    </VStack>
  );
};

const columnHelper = createColumnHelper<ByocStack>();

const columns = [
  columnHelper.accessor((stack) => stack.displayName ?? stack.name, {
    id: "name",
    header: "Name",
    sortingFn: "alphanumeric",
    cell: (info) => <NameCell stack={info.row.original} />,
  }),
  columnHelper.accessor((stack) => ("gcp" in stack.cloud ? "GCP" : "AWS"), {
    id: "cloud",
    header: "Cloud",
  }),
  columnHelper.accessor("region", { header: "Region" }),
  columnHelper.accessor((stack) => deriveByocStackStatus(stack, new Date()), {
    id: "status",
    header: "Status",
    // The statuses have no meaningful order.
    enableSorting: false,
    cell: (info) => {
      const status = info.getValue();
      const pill = STATUS_PILLS[status];
      return (
        <HStack spacing="3">
          <StatusPill status={pill.label} colorScheme={pill.colorScheme} />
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
  const table = useUniversalTable({
    data: stacks ?? [],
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
