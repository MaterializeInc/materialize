// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import React from "react";

import {
  buildQueryKeyPart,
  buildRegionQueryKey,
} from "~/api/buildQueryKeySchema";
import {
  buildSubscribeQuery,
  useSubscribe,
} from "~/api/materialize/useSubscribe";

import {
  createCluster,
  createIndex,
  createView,
  fetchConnectionRisk,
  fetchQuickstartState,
  readAsAgent,
  removeDemo,
  SeedProgress,
  setupSources,
  updateDelay,
} from "./api";
import { INITIAL_DELAYS, QUICKSTART_CLUSTER } from "./constants";
import {
  bookingsCountQuery,
  bookingsQuery,
  connectionRiskCountQuery,
  connectionRiskQuery,
  CountRow,
  flightStatusQuery,
  toConnectionRiskRow,
} from "./sql";

const key = (part: string) =>
  [...buildRegionQueryKey("quickstart"), buildQueryKeyPart(part)] as const;

export const quickstartQueryKeys = {
  state: () => key("state"),
  createCluster: () => key("createCluster"),
  setupSources: () => key("setupSources"),
  createView: () => key("createView"),
  createIndex: () => key("createIndex"),
  updateDelay: () => key("updateDelay"),
  removeDemo: () => key("removeDemo"),
  snapshot: () => key("snapshot"),
  indexedSnapshot: () => key("indexedSnapshot"),
  agentRead: () => key("agentRead"),
};

/** How much of the demo exists in the current environment. */
export function useQuickstartState() {
  return useQuery({
    queryKey: quickstartQueryKeys.state(),
    queryFn: ({ queryKey, signal }) =>
      fetchQuickstartState({ queryKey, requestOptions: { signal } }),
  });
}

/** A mutation that changes what exists, so the state is read again after it. */
function useBuildMutation<TVariables = void>(
  mutationKey: ReturnType<typeof key>,
  mutationFn: (variables: TVariables) => Promise<unknown>,
) {
  const queryClient = useQueryClient();
  return useMutation({
    mutationKey,
    mutationFn,
    onSettled: () =>
      queryClient.invalidateQueries({ queryKey: quickstartQueryKeys.state() }),
  });
}

export function useCreateCluster() {
  const queryKey = quickstartQueryKeys.createCluster();
  return useBuildMutation(queryKey, (size: string) =>
    createCluster({ size, queryKey }),
  );
}

export function useSetupSources() {
  const queryKey = quickstartQueryKeys.setupSources();
  return useBuildMutation(
    queryKey,
    (onProgress: (progress: SeedProgress) => void) =>
      setupSources({ queryKey, onProgress }),
  );
}

export function useCreateView() {
  const queryKey = quickstartQueryKeys.createView();
  return useBuildMutation(queryKey, () => createView({ queryKey }));
}

export function useCreateIndex() {
  const queryKey = quickstartQueryKeys.createIndex();
  return useBuildMutation(queryKey, () => createIndex({ queryKey }));
}

export function useRemoveDemo() {
  const queryKey = quickstartQueryKeys.removeDemo();
  return useBuildMutation(queryKey, (dropCluster: boolean) =>
    removeDemo({ dropCluster, queryKey }),
  );
}

export function useUpdateDelay() {
  const queryKey = quickstartQueryKeys.updateDelay();
  return useMutation({
    mutationKey: queryKey,
    mutationFn: (variables: { flight: string; minutes: number }) =>
      updateDelay({ ...variables, queryKey }),
  });
}

/**
 * The view queried once, with the time of the query. It is only read again
 * when asked, which is the point: without an index the answer goes stale.
 */
export function useConnectionRiskSnapshot({
  enabled,
  indexed = false,
}: {
  enabled: boolean;
  /**
   * Whether the view is indexed. The two are kept apart so that a timing
   * taken before the index is never shown as one taken after.
   */
  indexed?: boolean;
}) {
  return useQuery({
    enabled,
    queryKey: indexed
      ? quickstartQueryKeys.indexedSnapshot()
      : quickstartQueryKeys.snapshot(),
    queryFn: async ({ queryKey }) => {
      // The first query after CREATE INDEX waits for the index to fill.
      // Time the one after it, which is what every later query costs.
      if (indexed) await fetchConnectionRisk({ queryKey });
      const result = await fetchConnectionRisk({ queryKey });
      return { ...result, takenAt: new Date() };
    },
    staleTime: Infinity,
    gcTime: 0,
  });
}

export function useReadAsAgent() {
  const queryKey = quickstartQueryKeys.agentRead();
  return useMutation({
    mutationKey: queryKey,
    /** Takes the names the question might mention. */
    mutationFn: (names: string[]) => readAsAgent({ names, queryKey }),
  });
}

/** The live view's rows, pushed by Materialize as they change. */
export function useConnectionRisk() {
  const subscribe = React.useMemo(
    () => buildSubscribeQuery(connectionRiskQuery, { upsertKey: "traveler" }),
    [],
  );
  return useSubscribe({
    subscribe,
    clusterName: QUICKSTART_CLUSTER,
    upsertKey: (row) => row.data.traveler as string,
    select: (row) => toConnectionRiskRow(row.data),
  });
}

/** A row count that Materialize keeps pushing as it changes. */
function useLiveCount(query: typeof connectionRiskCountQuery) {
  const subscribe = React.useMemo(
    () => buildSubscribeQuery(query, { upsertKey: "k" }),
    [query],
  );
  const { data } = useSubscribe({
    subscribe,
    clusterName: QUICKSTART_CLUSTER,
    upsertKey: (row: { data: CountRow }) => String(row.data.k),
    select: (row: { data: CountRow }) => Number(row.data.n),
  });
  return data[0];
}

/** How many rows the live view has. */
export function useConnectionRiskCount() {
  return useLiveCount(connectionRiskCountQuery);
}

/** How many rows the bookings table has. */
export function useBookingCount() {
  return useLiveCount(bookingsCountQuery);
}

/** The named travelers' bookings, pushed as they book and cancel. */
export function useBookings() {
  const subscribe = React.useMemo(
    () => buildSubscribeQuery(bookingsQuery, { upsertKey: "traveler" }),
    [],
  );
  return useSubscribe({
    subscribe,
    clusterName: QUICKSTART_CLUSTER,
    upsertKey: (row) => row.data.traveler,
    select: (row) => row.data,
  });
}

/** Each flight's current delay and open seats, pushed as they change. */
export function useFlightStatus() {
  const subscribe = React.useMemo(
    () => buildSubscribeQuery(flightStatusQuery, { upsertKey: "flight" }),
    [],
  );
  const { data, ...rest } = useSubscribe({
    subscribe,
    clusterName: QUICKSTART_CLUSTER,
    upsertKey: (row) => row.data.flight,
    select: (row) => ({
      flight: row.data.flight,
      minutes: Number(row.data.delay_min),
      seatsLeft: Number(row.data.seats_left),
    }),
  });
  const status = React.useMemo(() => {
    const delays: Record<string, number> = { ...INITIAL_DELAYS };
    const seats: Record<string, number> = {};
    for (const { flight, minutes, seatsLeft } of data) {
      delays[flight] = minutes;
      seats[flight] = seatsLeft;
    }
    return { delays, seats };
  }, [data]);
  return { ...status, ...rest };
}
