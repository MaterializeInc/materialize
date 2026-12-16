// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { act, renderHook, waitFor } from "@testing-library/react";
import { millisecondsInMinute, millisecondsInSecond } from "date-fns/constants";

import { ByocStackGrant, CreateByocStackRequest } from "~/api/cloudGlobalApi";
import {
  buildByocStack,
  buildByocStackResponse,
  buildByocStacksResponse,
  buildCreateByocStackResponse,
  buildGrantByocStackResponse,
} from "~/api/mocks/cloudGlobalApiHandlers";
import {
  buildCreateRegionResponse,
  buildEnabledRegionReponse,
  buildPendingRegionResponse,
} from "~/api/mocks/cloudRegionApiHandlers";
import server from "~/api/mocks/server";
import { createProviderWrapper } from "~/test/utils";

import {
  useByocEnvironment,
  useByocStack,
  useByocStacks,
  useCreateByocEnvironment,
  useCreateByocStack,
  useGrantByocStack,
} from "./queries";

const CREATE_REQUEST: CreateByocStackRequest = {
  displayName: "Analytics",
  namePrefix: "analytics",
  region: "us-central1",
  cloud: { gcp: { projectId: "analytics-byoc" } },
};

const GRANT: ByocStackGrant = {
  deployerServiceAccountEmail:
    "analytics-deployer@analytics-byoc.iam.gserviceaccount.com",
  workloadIdentityProvider:
    "projects/1/locations/global/workloadIdentityPools/analytics-materialize/providers/analytics-deployer",
};

/** React Query's `refetchInterval` runs on `setInterval`. */
const usePollingTimers = () =>
  vi.useFakeTimers({
    toFake: [
      "Date",
      "setTimeout",
      "clearTimeout",
      "setInterval",
      "clearInterval",
    ],
  });

describe("BYOC stack queries", () => {
  afterEach(() => {
    vi.useRealTimers();
  });

  it("refreshes the stack list after creating a stack", async () => {
    server.use(buildByocStacksResponse(), buildCreateByocStackResponse());
    const { result } = renderHook(
      () => ({ stacks: useByocStacks(), create: useCreateByocStack() }),
      { wrapper: await createProviderWrapper() },
    );
    await waitFor(() => expect(result.current.stacks.data).toEqual([]));

    server.use(buildByocStacksResponse({ stacks: [buildByocStack()] }));
    await act(() => result.current.create.mutateAsync(CREATE_REQUEST));

    await waitFor(() =>
      expect(result.current.stacks.data?.map(({ name }) => name)).toEqual([
        "byoc-1",
      ]),
    );
  });

  it("updates the cached stack with the grant response", async () => {
    server.use(buildByocStackResponse(), buildGrantByocStackResponse());
    const { result } = renderHook(
      () => ({ stack: useByocStack("byoc-1"), grant: useGrantByocStack() }),
      { wrapper: await createProviderWrapper() },
    );
    await waitFor(() => expect(result.current.stack.data).toBeDefined());

    await act(() =>
      result.current.grant.mutateAsync({ name: "byoc-1", grant: GRANT }),
    );

    await waitFor(() =>
      expect(result.current.stack.data?.cloud).toEqual({
        gcp: { projectId: "analytics-byoc", awaitingGrant: false },
      }),
    );
  });

  it("polls a stack until it is Ready", async () => {
    server.use(buildByocStackResponse());
    usePollingTimers();
    const { result } = renderHook(() => useByocStack("byoc-1"), {
      wrapper: await createProviderWrapper(),
    });
    await vi.advanceTimersByTimeAsync(millisecondsInSecond);
    expect(result.current.data?.phase).toBe("Applying");

    server.use(
      buildByocStackResponse({ payload: buildByocStack({ phase: "Ready" }) }),
    );
    await vi.advanceTimersByTimeAsync(15 * millisecondsInSecond);
    expect(result.current.data?.phase).toBe("Ready");

    server.use(buildByocStackResponse());
    await vi.advanceTimersByTimeAsync(millisecondsInMinute);
    expect(result.current.data?.phase).toBe("Ready");
  });

  it("stops polling a stack once it is gone", async () => {
    const deleting = buildByocStack({ phase: "Deleting" });
    server.use(buildByocStackResponse({ payload: deleting }));
    usePollingTimers();
    const { result } = renderHook(() => useByocStack("byoc-1"), {
      wrapper: await createProviderWrapper(),
    });
    await vi.advanceTimersByTimeAsync(millisecondsInSecond);
    expect(result.current.data?.phase).toBe("Deleting");
    // NOTE: React Query re-renders only for result fields that were read, so
    // `isError` has to be read before it changes.
    expect(result.current.isError).toBe(false);

    server.use(buildByocStackResponse({ status: 404 }));
    await vi.advanceTimersByTimeAsync(15 * millisecondsInSecond);
    expect(result.current.isError).toBe(true);

    server.use(buildByocStackResponse({ payload: deleting }));
    await vi.advanceTimersByTimeAsync(millisecondsInMinute);
    expect(result.current.isError).toBe(true);
  });

  it("polls the stack list until every stack is Ready", async () => {
    const ready = buildByocStack({ name: "byoc-1", phase: "Ready" });
    server.use(
      buildByocStacksResponse({
        stacks: [ready, buildByocStack({ name: "byoc-2" })],
      }),
    );
    usePollingTimers();
    const { result } = renderHook(() => useByocStacks(), {
      wrapper: await createProviderWrapper(),
    });
    const phases = () => result.current.data?.map(({ phase }) => phase);
    await vi.advanceTimersByTimeAsync(millisecondsInSecond);
    expect(phases()).toEqual(["Ready", "Applying"]);

    server.use(
      buildByocStacksResponse({
        stacks: [ready, buildByocStack({ name: "byoc-2", phase: "Ready" })],
      }),
    );
    await vi.advanceTimersByTimeAsync(15 * millisecondsInSecond);
    expect(phases()).toEqual(["Ready", "Ready"]);

    server.use(
      buildByocStacksResponse({
        stacks: [ready, buildByocStack({ name: "byoc-2" })],
      }),
    );
    await vi.advanceTimersByTimeAsync(millisecondsInMinute);
    expect(phases()).toEqual(["Ready", "Ready"]);
  });

  it("polls a stack's environment until it has applied", async () => {
    server.use(buildPendingRegionResponse("enablement-pending"));
    usePollingTimers();
    const { result } = renderHook(() => useByocEnvironment("byoc-1"), {
      wrapper: await createProviderWrapper(),
    });
    await vi.advanceTimersByTimeAsync(millisecondsInSecond);
    expect(result.current.data?.regionState).toBe("enablement-pending");

    server.use(buildEnabledRegionReponse({ upToDate: "Unknown" }));
    await vi.advanceTimersByTimeAsync(15 * millisecondsInSecond);
    expect(result.current.data?.regionInfo?.upToDate).toBe("Unknown");

    server.use(buildEnabledRegionReponse());
    await vi.advanceTimersByTimeAsync(15 * millisecondsInSecond);
    expect(result.current.data?.regionInfo?.upToDate).toBe("True");
  });

  it("refreshes a stack's environment after creating it", async () => {
    server.use(buildCreateRegionResponse());
    const { result } = renderHook(
      () => ({
        environment: useByocEnvironment("byoc-1"),
        create: useCreateByocEnvironment(),
      }),
      { wrapper: await createProviderWrapper() },
    );
    await waitFor(() =>
      expect(result.current.environment.data?.regionState).toBe("disabled"),
    );

    server.use(buildPendingRegionResponse("enablement-pending"));
    await act(() => result.current.create.mutateAsync("byoc-1"));

    await waitFor(() =>
      expect(result.current.environment.data?.regionState).toBe(
        "enablement-pending",
      ),
    );
  });
});
