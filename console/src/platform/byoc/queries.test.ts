// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { act, renderHook, waitFor } from "@testing-library/react";
import { millisecondsInMinute } from "date-fns/constants";

import {
  ByocStack,
  ByocStackGrant,
  CreateByocStackRequest,
} from "~/api/cloudGlobalApi";
import { buildByocStackApi } from "~/api/mocks/cloudGlobalApiHandlers";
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

const buildStack = (name: string): ByocStack => ({
  name,
  phase: "Applying",
  region: "us-central1",
  namePrefix: "analytics",
  cloud: { gcp: { projectId: "analytics-byoc", awaitingGrant: false } },
  deploymentMode: "Byoc",
  externalId: "4f8e2c1a-9b3d-4e6f-8a2b-1c3d5e7f9a0b",
});

const useApi = (options: Parameters<typeof buildByocStackApi>[0] = {}) => {
  const api = buildByocStackApi(options);
  server.use(...api.handlers);
  return api;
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

const createStack = async () => {
  const { result } = renderHook(() => useCreateByocStack(), {
    wrapper: await createProviderWrapper(),
  });
  let stack: ByocStack | undefined;
  await act(async () => {
    stack = await result.current.mutateAsync(CREATE_REQUEST);
  });
  if (!stack) throw new Error("no stack created");
  return stack;
};

describe("BYOC stack queries", () => {
  afterEach(() => {
    vi.useRealTimers();
  });

  it("creates a GCP stack waiting for its grant, which the grant clears", async () => {
    useApi();
    const stack = await createStack();
    expect(stack.cloud).toEqual({
      gcp: { projectId: "analytics-byoc", awaitingGrant: true },
    });
    const { result } = renderHook(
      () => ({
        stack: useByocStack(stack.name),
        grant: useGrantByocStack(),
      }),
      { wrapper: await createProviderWrapper() },
    );
    await waitFor(() => expect(result.current.stack.data).toBeDefined());

    await act(() =>
      result.current.grant.mutateAsync({ name: stack.name, grant: GRANT }),
    );

    await waitFor(() =>
      expect(result.current.stack.data?.cloud).toEqual({
        gcp: { projectId: "analytics-byoc", awaitingGrant: false },
      }),
    );
  });

  it("polls a stack until it is Ready", async () => {
    const api = useApi({ stacks: [buildStack("byoc-1")] });
    usePollingTimers();
    const { result } = renderHook(() => useByocStack("byoc-1"), {
      wrapper: await createProviderWrapper(),
    });
    await vi.advanceTimersByTimeAsync(1_000);
    expect(result.current.data?.phase).toBe("Applying");

    api.updateStack("byoc-1", { phase: "Ready" });
    await vi.advanceTimersByTimeAsync(15_000);
    expect(result.current.data?.phase).toBe("Ready");

    api.updateStack("byoc-1", { phase: "Applying" });
    await vi.advanceTimersByTimeAsync(millisecondsInMinute);
    expect(result.current.data?.phase).toBe("Ready");
  });

  it("polls the stack list until every stack is Ready", async () => {
    const api = useApi({
      stacks: [
        { ...buildStack("byoc-1"), phase: "Ready" },
        buildStack("byoc-2"),
      ],
    });
    usePollingTimers();
    const { result } = renderHook(() => useByocStacks(), {
      wrapper: await createProviderWrapper(),
    });
    const phases = () => result.current.data?.map(({ phase }) => phase);
    await vi.advanceTimersByTimeAsync(1_000);
    expect(phases()).toEqual(["Ready", "Applying"]);

    api.updateStack("byoc-2", { phase: "Ready" });
    await vi.advanceTimersByTimeAsync(15_000);
    expect(phases()).toEqual(["Ready", "Ready"]);

    api.updateStack("byoc-2", { phase: "Applying" });
    await vi.advanceTimersByTimeAsync(millisecondsInMinute);
    expect(phases()).toEqual(["Ready", "Ready"]);
  });

  it("polls a stack's environment until it is enabled, with no connection addresses", async () => {
    const api = useApi({ stacks: [buildStack("byoc-1")] });
    const { result: createEnvironment } = renderHook(
      () => useCreateByocEnvironment(),
      { wrapper: await createProviderWrapper() },
    );
    await act(() => createEnvironment.current.mutateAsync("byoc-1"));

    usePollingTimers();
    const { result } = renderHook(() => useByocEnvironment("byoc-1"), {
      wrapper: await createProviderWrapper(),
    });
    await vi.advanceTimersByTimeAsync(1_000);
    expect(result.current.data?.regionState).toBe("enablement-pending");

    api.enableEnvironment("byoc-1");
    await vi.advanceTimersByTimeAsync(15_000);
    expect(result.current.data?.regionState).toBe("enabled");
    expect(result.current.data?.regionInfo?.sqlAddress).toBeUndefined();
  });
});
