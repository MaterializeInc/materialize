// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import {
  QueryClient,
  useMutation,
  useQuery,
  useQueryClient,
} from "@tanstack/react-query";
import { millisecondsInSecond } from "date-fns/constants";

import {
  buildGlobalQueryKey,
  buildQueryKeyPart,
} from "~/api/buildQueryKeySchema";
import {
  ByocOidcProvider,
  ByocOidcProviderRequest,
  ByocStack,
  ByocStackGrant,
  createByocStack,
  CreateByocStackRequest,
  createRegion,
  getByocStack,
  getRegion,
  grantByocStack,
  listByocStacks,
  updateByocStack,
} from "~/api/cloudGlobalApi";

import { deriveByocEnvironmentStatus, isStackNotFound } from "./setupStatus";

/** The global API serves a stack's environment as region `byoc/<stack name>`. */
const BYOC_CLOUD_PROVIDER = "byoc";

const SETUP_POLL_INTERVAL_MS = 15 * millisecondsInSecond;

export const byocQueryKeys = {
  all: () => buildGlobalQueryKey("byoc"),
  stacks: () => [...byocQueryKeys.all(), buildQueryKeyPart("stacks")] as const,
  stack: (name: string) =>
    [...byocQueryKeys.all(), buildQueryKeyPart("stack", { name })] as const,
  environment: (stackName: string) =>
    [
      ...byocQueryKeys.all(),
      buildQueryKeyPart("environment", { stackName }),
    ] as const,
};

/** The organization's BYOC stacks, polled while any of them isn't Ready. */
export function useByocStacks() {
  return useQuery({
    queryKey: byocQueryKeys.stacks(),
    queryFn: async ({ signal }) => {
      const response = await listByocStacks({ signal });
      return response.data.data;
    },
    refetchInterval: (query) =>
      query.state.data?.some((stack) => stack.phase !== "Ready")
        ? SETUP_POLL_INTERVAL_MS
        : false,
  });
}

/** A BYOC stack, polled until it is Ready or gone. */
export function useByocStack(name: string) {
  return useQuery({
    queryKey: byocQueryKeys.stack(name),
    queryFn: async ({ queryKey, signal }) => {
      const [, { name: stackName }] = queryKey;
      const response = await getByocStack(stackName, { signal });
      return response.data;
    },
    refetchInterval: (query) =>
      query.state.data?.phase === "Ready" || isStackNotFound(query.state.error)
        ? false
        : SETUP_POLL_INTERVAL_MS,
  });
}

/** A BYOC stack's environment, polled until it is running. */
export function useByocEnvironment(stackName: string) {
  return useQuery({
    queryKey: byocQueryKeys.environment(stackName),
    queryFn: async ({ queryKey, signal }) => {
      const [, { stackName: name }] = queryKey;
      const response = await getRegion(BYOC_CLOUD_PROVIDER, name, { signal });
      return response.data;
    },
    refetchInterval: (query) =>
      query.state.data &&
      deriveByocEnvironmentStatus(query.state.data) === "ready"
        ? false
        : SETUP_POLL_INTERVAL_MS,
  });
}

function cacheStack(queryClient: QueryClient, stack: ByocStack) {
  queryClient.setQueryData(byocQueryKeys.stack(stack.name), stack);
  return queryClient.invalidateQueries({ queryKey: byocQueryKeys.stacks() });
}

/**
 * Creates a BYOC stack. A GCP stack waits for `useGrantByocStack` before it
 * provisions.
 */
export function useCreateByocStack() {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: async (request: CreateByocStackRequest) => {
      const response = await createByocStack(request);
      return response.data;
    },
    onSuccess: (stack) => cacheStack(queryClient, stack),
  });
}

/** Sets or replaces a GCP stack's grant, which starts a waiting stack. */
export function useGrantByocStack() {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: async ({
      name,
      grant,
    }: {
      name: string;
      grant: ByocStackGrant;
    }) => {
      const response = await grantByocStack(name, grant);
      return response.data;
    },
    onSuccess: (stack) => cacheStack(queryClient, stack),
  });
}

/**
 * Replaces the IdPs users sign in to a stack with by the list `change` makes
 * from the current ones. A provider left out is removed, with its secret.
 */
export function useSetByocStackOidcProviders() {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: async ({
      name,
      change,
    }: {
      name: string;
      change: (providers: ByocOidcProvider[]) => ByocOidcProviderRequest[];
    }) => {
      // Read just before the write, so a change made elsewhere isn't lost.
      const current = await getByocStack(name);
      const response = await updateByocStack(name, {
        oidcProviders: change(current.data.oidcProviders),
      });
      return response.data;
    },
    onSuccess: async (stack) => {
      // A poll that started before the write would put the old list back.
      await queryClient.cancelQueries({
        queryKey: byocQueryKeys.stack(stack.name),
      });
      return cacheStack(queryClient, stack);
    },
  });
}

/**
 * Creates a BYOC stack's environment. It can run right after the stack is
 * created: the stack-deployer waits for the stack to be Ready before it
 * provisions the environment.
 */
export function useCreateByocEnvironment() {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: async (stackName: string) => {
      await createRegion(BYOC_CLOUD_PROVIDER, stackName);
      return stackName;
    },
    onSuccess: (stackName) =>
      queryClient.invalidateQueries({
        queryKey: byocQueryKeys.environment(stackName),
      }),
  });
}
