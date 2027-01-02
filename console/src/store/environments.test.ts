// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { useQueryClient } from "@tanstack/react-query";
import { act, renderHook, waitFor } from "@testing-library/react";
import { useAtomValue } from "jotai";
import { delay, http, HttpResponse } from "msw";

import { buildRegionQueryKey } from "~/api/buildQueryKeySchema";
import NetworkPolicyError from "~/api/materialize/NetworkPolicyError";
import { buildCloudRegionsReponse } from "~/api/mocks/cloudGlobalApiHandlers";
import {
  buildCreateRegionResponse,
  buildEnabledRegionReponse,
  buildNetworkErrorRegionResponse,
  buildPendingRegionResponse,
  buildServerErrorRegionResponse,
} from "~/api/mocks/cloudRegionApiHandlers";
import {
  badRequestHandler,
  successfulHealthCheckResponse,
} from "~/api/mocks/materializeHandlers";
import { useSetInitialRegion } from "~/hooks/useSetInitialRegion";
import { getStore, resetStore } from "~/jotai";
import useCreateEnvironment from "~/platform/environment-not-ready/useCreateEnvironment";
import {
  createProviderWrapper,
  creatingEnvironment,
  defaultRegionId,
  disabledEnvironment,
  healthyEnvironment,
  setFakeEnvironment,
} from "~/test/utils";
import { parseDbVersion } from "~/version/api";

import server from "../api/mocks/server";
import { SELECTED_REGION_KEY } from "./cloudRegions";
import {
  currentEnvironmentState,
  currentRegionIdAtom,
  EnabledEnvironment,
  EnvironmentError,
  environmentMeetsVersion,
  environmentQueryKeys,
  EnvironmentsWithHealth,
  environmentsWithHealth,
  fetchEnvironmentHealth,
  usePollEnvironmentHealth,
  useWatchSpinningUpEnvironments,
} from "./environments";
import { isFocusedState } from "./focus";

let Wrapper: React.FunctionComponent;

const enabledEnvironment: EnabledEnvironment = {
  errors: [],
  state: "enabled",
  status: { health: "pending", errors: [] },
  httpAddress: "8zpze6ltqnsjok9vvf2i99st5.us-east-1.aws.example.com:443",
  sqlAddress: "8zpze6ltqnsjok9vvf2i99st5.us-east-1.aws.example.com:6875",
  resolvable: true,
  upToDate: "True",
  enabledAt: new Date().toISOString(),
};

const enabledStillBootingEnvironment: EnabledEnvironment = {
  ...enabledEnvironment,
  resolvable: false,
};

describe("store/environments", () => {
  beforeEach(() => {
    server.use(buildCloudRegionsReponse());
  });

  describe("environmentMeetsVersion", () => {
    const atVersion = (version: string): EnabledEnvironment => ({
      ...enabledEnvironment,
      status: {
        health: "healthy",
        version: parseDbVersion(`v${version} (abc123)`),
        errors: [],
      },
    });

    it.each([
      ["null without an environment", undefined, null],
      ["null for an environment that is not healthy", enabledEnvironment, null],
      ["false below the version", atVersion("26.48.5"), false],
      ["true for a dev build of the version", atVersion("26.49.0-dev.0"), true],
      ["true above the version", atVersion("26.50.0"), true],
    ])("is %s", (_name, environment, expected) => {
      expect(environmentMeetsVersion(environment, "26.49.0-dev")).toBe(
        expected,
      );
    });
  });

  describe("fetchEnvironmentHealth", () => {
    it("return healthy for a successful response", async () => {
      server.use(successfulHealthCheckResponse);
      const result = await fetchEnvironmentHealth(enabledEnvironment);
      expect(result.health).toEqual("healthy");
    });

    it("should return booting for a SQL error while still within the boot window", async () => {
      server.use(badRequestHandler);
      const result = await fetchEnvironmentHealth(enabledEnvironment);
      expect(result.health).toEqual("booting");
    });

    it("should return crashed for a SQL error after the boot window", async () => {
      server.use(badRequestHandler);
      const result = await fetchEnvironmentHealth(
        enabledEnvironment,
        10_000,
        { seconds: 0.001 }, // 1ms max boot time (already exceeded)
      );
      expect(result.health).toEqual("crashed");
      const { errors } = result as { errors?: EnvironmentError[] };
      expect(errors).toEqual([
        {
          message: "Environmentd health check failed",
        },
        {
          message: "bad request",
        },
      ]);
    });

    it("should return crashed when max boot time has elapsed and a network error occurs", async () => {
      server.use(
        http.post("*/api/sql", () => {
          return HttpResponse.error();
        }),
      );
      const result = await fetchEnvironmentHealth(
        enabledEnvironment,
        10_000,
        { seconds: 0.001 }, // 1ms max boot time (already exceeded)
      );
      expect(result.health).toEqual("crashed");
      const { errors } = result as { errors?: EnvironmentError[] };
      expect(errors).toEqual([
        {
          message:
            "Environment not resolvable for more than 0.001 seconds after creation",
          details: expect.any(Error),
        },
      ]);
    });

    it("should return crashed when not resolvable for longer than max boot time", async () => {
      const result = await fetchEnvironmentHealth(
        enabledStillBootingEnvironment,
        10_000, // 10 second timeout
        { seconds: 0.001 }, // 1ms max boot time
      );
      expect(result.health).toEqual("crashed");
      const { errors } = result as { errors?: EnvironmentError[] };
      expect(errors).toEqual([
        {
          message:
            "Environment not resolvable for more than 0.001 seconds after creation",
          details: expect.objectContaining({
            name: "Error",
            message: "Environment unresolvable",
          }),
        },
      ]);
    });

    it("should return crashed when not responsive for longer than max boot time", async () => {
      server.use(
        http.post("*/api/sql", () => {
          return HttpResponse.error();
        }),
      );
      const result = await fetchEnvironmentHealth(
        enabledEnvironment,
        10_000,
        { seconds: 0.001 }, // 1ms max boot time (already exceeded)
      );
      expect(result.health).toEqual("crashed");
      const { errors } = result as { errors?: EnvironmentError[] };
      expect(errors).toEqual([
        {
          message: expect.stringMatching(
            "Environment not resolvable for more than 0.001 seconds after creation",
          ),
          details: expect.any(Error),
        },
      ]);
    });

    it("should return booting if the environment is not resolvable, and we have not reached max boot time", async () => {
      const result = await fetchEnvironmentHealth(
        enabledStillBootingEnvironment,
      );
      expect(result.health).toEqual("booting");
    });

    it("should return blocked if the environment returns an organization blocked response", async () => {
      server.use(
        http.post("*/api/sql", () => {
          return new Promise<Response>((resolve) => {
            return resolve(
              HttpResponse.json(
                {
                  message: "login blocked",
                  code: "MZ010",
                  detail:
                    "Your organization has been blocked. Please contact support.",
                },
                { status: 403 },
              ),
            );
          });
        }),
      );
      const result = await fetchEnvironmentHealth(enabledEnvironment);
      expect(result.health).toEqual("blocked");
      const { errors } = result as { errors?: EnvironmentError[] };
      expect(errors).toEqual([]);
    });

    it("should return blocked if the environment returns a network policy blocked response", async () => {
      server.use(
        http.post("*/api/sql", () => {
          return new Promise<Response>((resolve) => {
            return resolve(
              HttpResponse.json(
                {
                  message: "session denied",
                  code: "MZ011",
                  detail: "Access denied for address 127.0.0.1",
                },
                { status: 403 },
              ),
            );
          });
        }),
      );
      const result = await fetchEnvironmentHealth(enabledEnvironment);
      expect(result.health).toEqual("blocked");
      const { errors } = result as { errors?: EnvironmentError[] };
      expect(errors).toHaveLength(1);
      const error = errors![0].details;
      expect(error).toBeInstanceOf(NetworkPolicyError);
    });
  });

  describe("currentRegionIdAtom", () => {
    const healthyRegionQueryKey = [
      {
        scope: "scope",
        regionId: defaultRegionId,
        environmentVersion: "0.99.0",
      },
    ];

    // A fresh store, so nothing has read the region before the assertions.
    beforeEach(() => resetStore());

    it("gives the first region query key the selected region and its version", async () => {
      await setFakeEnvironment(
        getStore().set,
        defaultRegionId,
        healthyEnvironment,
      );

      expect(buildRegionQueryKey("scope")).toEqual(healthyRegionQueryKey);
    });

    it("gives the first region query key the default region once it has loaded", async () => {
      getStore().set(
        environmentsWithHealth,
        new Map([[defaultRegionId, healthyEnvironment]]),
      );
      await getStore().get(currentRegionIdAtom);

      expect(buildRegionQueryKey("scope")).toEqual(healthyRegionQueryKey);
    });

    it("renders the current environment without suspending once a region is selected", async () => {
      const wrapper = await createProviderWrapper({
        initializeState: ({ set }) =>
          setFakeEnvironment(set, defaultRegionId, healthyEnvironment),
      });

      const { result } = renderHook(
        () => useAtomValue(currentEnvironmentState),
        { wrapper },
      );

      expect(result.current).toEqual(healthyEnvironment);
    });
  });

  describe("usePollEnvironmentHealth", () => {
    beforeEach(async () => {
      Wrapper = await createProviderWrapper();
      const store = getStore();
      store.set(environmentsWithHealth, undefined);
    });

    it("correctly reports healthy environments", async () => {
      server.use(buildEnabledRegionReponse(), successfulHealthCheckResponse);
      const store = getStore();
      renderHook(
        () =>
          usePollEnvironmentHealth({
            intervalMs: 5000,
            canAccessDatabase: true,
          }),
        {
          wrapper: Wrapper,
        },
      );
      // wait for health check to run
      let environments: EnvironmentsWithHealth | undefined;
      await waitFor(
        () => {
          environments = store.get(environmentsWithHealth);
          expect(environments).toBeTruthy();
        },
        { timeout: 5_000 },
      );
      const usEast = environments?.get("aws/us-east-1");
      const euWest = environments?.get("aws/eu-west-1");
      expect(usEast).toEqual(
        expect.objectContaining({
          state: "enabled",
          resolvable: true,
          status: expect.objectContaining({
            health: "healthy",
          }),
        }),
      );
      expect(euWest).toEqual(
        expect.objectContaining({
          state: "enabled",
          resolvable: true,
          status: expect.objectContaining({
            health: "healthy",
          }),
        }),
      );
    });

    it("skips the region API for users without database access", async () => {
      const regionRequest = vi.fn();
      server.use(
        http.get("*/api/region/*", () => {
          regionRequest();
          return HttpResponse.json({});
        }),
      );
      const store = getStore();
      renderHook(
        () =>
          usePollEnvironmentHealth({
            intervalMs: 5000,
            canAccessDatabase: false,
          }),
        { wrapper: Wrapper },
      );
      await waitFor(() => {
        expect(store.get(environmentsWithHealth)).toBeTruthy();
      });
      expect(store.get(environmentsWithHealth)?.get("aws/us-east-1")).toEqual({
        state: "disabled",
        errors: [],
      });
      expect(regionRequest).not.toHaveBeenCalled();
    });

    it("correctly reports environments that are pending enablement as creating", async () => {
      server.use(buildPendingRegionResponse("enablement-pending"));
      const store = getStore();
      renderHook(
        () =>
          usePollEnvironmentHealth({
            intervalMs: 5000,
            canAccessDatabase: true,
          }),
        {
          wrapper: Wrapper,
        },
      );
      // wait for health check to run
      let environments: EnvironmentsWithHealth | undefined;
      await waitFor(() => {
        environments = store.get(environmentsWithHealth);
        expect(environments).toBeTruthy();
      });
      const usEast = environments?.get("aws/us-east-1");
      const euWest = environments?.get("aws/eu-west-1");
      expect(usEast).toEqual({
        state: "creating",
        errors: [],
      });
      expect(euWest).toEqual({
        state: "creating",
        errors: [],
      });
    });

    it("carries the rollout phase the region API reports", async () => {
      server.use(
        http.get("*/api/region/:cloudProvider/:region", () =>
          HttpResponse.json(
            { regionState: "enablement-pending", deploymentPhase: "starting" },
            { status: 202 },
          ),
        ),
      );
      const store = getStore();
      renderHook(
        () =>
          usePollEnvironmentHealth({
            intervalMs: 5000,
            canAccessDatabase: true,
          }),
        {
          wrapper: Wrapper,
        },
      );
      let environments: EnvironmentsWithHealth | undefined;
      await waitFor(() => {
        environments = store.get(environmentsWithHealth);
        expect(environments).toBeTruthy();
      });
      expect(environments?.get("aws/us-east-1")).toEqual({
        state: "creating",
        deploymentPhase: "starting",
        errors: [],
      });
    });

    it("correctly reports environments that are pending deletion as disabled", async () => {
      server.use(buildPendingRegionResponse("deletion-pending"));
      const store = getStore();
      renderHook(
        () =>
          usePollEnvironmentHealth({
            intervalMs: 5000,
            canAccessDatabase: true,
          }),
        {
          wrapper: await createProviderWrapper({ store }),
        },
      );
      // wait for health check to run
      let environments: EnvironmentsWithHealth | undefined;
      await waitFor(() => {
        environments = store.get(environmentsWithHealth);
        expect(environments).toBeTruthy();
      });
      const usEast = environments?.get("aws/us-east-1");
      const euWest = environments?.get("aws/eu-west-1");
      expect(usEast).toEqual({
        state: "disabled",
        errors: [],
      });
      expect(euWest).toEqual({
        state: "disabled",
        errors: [],
      });
    });

    it("correctly reports soft deleted environments as disabled", async () => {
      server.use(buildPendingRegionResponse("soft-deleted"));
      const store = getStore();
      renderHook(
        () =>
          usePollEnvironmentHealth({
            intervalMs: 5000,
            canAccessDatabase: true,
          }),
        {
          wrapper: Wrapper,
        },
      );
      // wait for health check to run
      let environments: EnvironmentsWithHealth | undefined;
      await waitFor(() => {
        environments = store.get(environmentsWithHealth);
        expect(environments).toBeTruthy();
      });
      const usEast = environments?.get("aws/us-east-1");
      const euWest = environments?.get("aws/eu-west-1");
      expect(usEast).toEqual({
        state: "disabled",
        errors: [],
      });
      expect(euWest).toEqual({
        state: "disabled",
        errors: [],
      });
    });

    it("correctly reports disabled environments", async () => {
      const store = getStore();
      renderHook(
        () =>
          usePollEnvironmentHealth({
            intervalMs: 5000,
            canAccessDatabase: true,
          }),
        {
          wrapper: Wrapper,
        },
      );
      // wait for health check to run
      let environments: EnvironmentsWithHealth | undefined;
      await waitFor(() => {
        environments = store.get(environmentsWithHealth);
        expect(environments).toBeTruthy();
      });
      const usEast = environments?.get("aws/us-east-1");
      const euWest = environments?.get("aws/eu-west-1");
      expect(usEast).toEqual({
        state: "disabled",
        errors: [],
      });
      expect(euWest).toEqual({
        state: "disabled",
        errors: [],
      });
    });

    it("correctly reports region errors", async () => {
      server.use(buildServerErrorRegionResponse());
      const store = getStore();
      renderHook(
        () =>
          usePollEnvironmentHealth({
            intervalMs: 5000,
            canAccessDatabase: true,
          }),
        {
          wrapper: await createProviderWrapper({ store }),
        },
      );
      // wait for health check to run
      let environments: EnvironmentsWithHealth | undefined;
      await waitFor(() => {
        environments = store.get(environmentsWithHealth);
        expect(environments).toBeTruthy();
      });
      const usEast = environments?.get("aws/us-east-1");
      const euWest = environments?.get("aws/eu-west-1");
      expect(usEast).toEqual({
        state: "unknown",
        errors: [expect.objectContaining({ message: "Get region failed" })],
      });
      expect(euWest).toEqual({
        state: "unknown",
        errors: [expect.objectContaining({ message: "Get region failed" })],
      });
    });

    it("reports enabled regions without connection details as unknown", async () => {
      server.use(
        buildEnabledRegionReponse({
          sqlAddress: undefined,
          httpAddress: undefined,
        }),
      );
      const store = getStore();
      renderHook(
        () =>
          usePollEnvironmentHealth({
            intervalMs: 5000,
            canAccessDatabase: true,
          }),
        {
          wrapper: Wrapper,
        },
      );
      let environments: EnvironmentsWithHealth | undefined;
      await waitFor(() => {
        environments = store.get(environmentsWithHealth);
        expect(environments).toBeTruthy();
      });
      expect(environments?.get("aws/us-east-1")).toEqual({
        state: "unknown",
        errors: [{ message: "Region has no connection details" }],
      });
    });

    it("correctly reports crashed environments", async () => {
      server.use(
        buildEnabledRegionReponse(),
        // simulates a environment that's in a bad state
        http.post("*/api/sql", () => {
          return new HttpResponse(null, { status: 500 });
        }),
      );
      const store = getStore();
      renderHook(
        () =>
          usePollEnvironmentHealth({
            intervalMs: 5000,
            canAccessDatabase: true,
          }),
        {
          wrapper: await createProviderWrapper({ store }),
        },
      );
      // wait for health check to run
      await act(() => new Promise((resolve) => setTimeout(resolve, 1)));
      let environments: EnvironmentsWithHealth | undefined;
      await waitFor(() => {
        environments = store.get(environmentsWithHealth);
        expect(environments).toBeTruthy();
      });
      const usEast = environments?.get("aws/us-east-1");
      const euWest = environments?.get("aws/eu-west-1");
      expect(usEast).toEqual(
        expect.objectContaining({
          state: "enabled",
          errors: [],
          status: expect.objectContaining({
            health: "crashed",
            errors: [
              expect.objectContaining({
                message: "Environmentd health check failed",
              }),
              expect.objectContaining({
                message: "Error running query.",
              }),
            ],
          }),
        }),
      );
      expect(euWest).toEqual(
        expect.objectContaining({
          state: "enabled",
          errors: [],
          status: expect.objectContaining({
            health: "crashed",
            errors: [
              expect.objectContaining({
                message: "Environmentd health check failed",
              }),
              expect.objectContaining({
                message: "Error running query.",
              }),
            ],
          }),
        }),
      );
    });

    it("failed region api requests don't disable the environment", async () => {
      server.use(buildEnabledRegionReponse(), successfulHealthCheckResponse);
      const store = getStore();
      renderHook(
        () =>
          usePollEnvironmentHealth({
            intervalMs: 100,
            canAccessDatabase: true,
          }),
        {
          wrapper: await createProviderWrapper({ store }),
        },
      );
      // set focused, otherwise we won't poll
      act(() => store.set(isFocusedState, true));
      let environments: EnvironmentsWithHealth | undefined;
      // wait for initial health check to run
      await waitFor(() => {
        environments = store.get(environmentsWithHealth);
        expect(environments).toBeTruthy();
      });
      server.use(buildNetworkErrorRegionResponse());
      // wait for polling
      await waitFor(() => {
        environments = store.get(environmentsWithHealth);
        const usEast = environments?.get("aws/us-east-1");
        expect(usEast).toEqual(
          expect.objectContaining({
            state: "enabled",
            errors: [
              expect.objectContaining({
                message: "Get region failed",
              }),
            ],
            status: expect.objectContaining({
              health: "healthy",
              errors: [],
            }),
          }),
        );

        const euWest = environments?.get("aws/eu-west-1");
        expect(euWest).toEqual(
          expect.objectContaining({
            state: "enabled",
            errors: [
              expect.objectContaining({
                message: "Get region failed",
              }),
            ],
            status: expect.objectContaining({
              health: "healthy",
              errors: [],
            }),
          }),
        );
      });
    });
  });

  describe("useWatchSpinningUpEnvironments", () => {
    const US_EAST = defaultRegionId;
    const EU_WEST = "aws/eu-west-1";

    beforeEach(async () => {
      Wrapper = await createProviderWrapper();
      getStore().set(environmentsWithHealth, undefined);
    });

    const enabledRegionResponse = (regionInfo: object = {}) =>
      HttpResponse.json({
        regionState: "enabled",
        regionInfo: {
          sqlAddress: enabledEnvironment.sqlAddress,
          httpAddress: enabledEnvironment.httpAddress,
          resolvable: true,
          upToDate: "True",
          enabledAt: "2022-11-11T00:20:14Z",
          ...regionInfo,
        },
      });
    const creatingRegionResponse = () =>
      HttpResponse.json({ regionState: "enablement-pending" }, { status: 202 });
    const bootingRegionResponse = () =>
      enabledRegionResponse({
        resolvable: false,
        enabledAt: new Date().toISOString(),
      });

    /** Serves each region from `respond` and counts requests per region. */
    const serveRegions = (respond: (regionId: string) => Response) => {
      const requests: Record<string, number> = { [US_EAST]: 0, [EU_WEST]: 0 };
      server.use(
        http.get("*/api/region/:cloudProvider/:region", ({ params }) => {
          const regionId = `${params.cloudProvider}/${params.region}`;
          requests[regionId] += 1;
          return respond(regionId);
        }),
        successfulHealthCheckResponse,
      );
      return requests;
    };

    /** Renders the full poll and the watcher, and waits for the first poll. */
    const renderPolling = async () => {
      const store = getStore();
      const rendered = renderHook(
        () => {
          usePollEnvironmentHealth({
            intervalMs: 30_000,
            canAccessDatabase: true,
          });
          useWatchSpinningUpEnvironments({ canAccessDatabase: true });
          return {
            queryClient: useQueryClient(),
            createEnvironment: useCreateEnvironment(),
          };
        },
        { wrapper: Wrapper },
      );
      // set focused, otherwise we won't poll
      act(() => store.set(isFocusedState, true));
      await waitFor(() => {
        expect(store.get(environmentsWithHealth)).toBeTruthy();
      });
      return rendered;
    };

    const environment = (regionId: string) =>
      getStore().get(environmentsWithHealth)?.get(regionId);
    const healthy = expect.objectContaining({
      state: "enabled",
      status: expect.objectContaining({ health: "healthy" }),
    });

    /** Records every state the store holds for a region from now on. */
    const recordStates = (regionId: string) => {
      const states: string[] = [];
      getStore().sub(environmentsWithHealth, () => {
        const next = environment(regionId);
        if (next) states.push(next.state);
      });
      return states;
    };

    it.each([
      ["being created", creatingRegionResponse],
      ["booting", bootingRegionResponse],
    ])(
      "picks up a healthy environment within seconds of it %s",
      async (_name, spinningUpResponse) => {
        serveRegions(spinningUpResponse);
        await renderPolling();

        serveRegions(() => enabledRegionResponse());

        // Shorter than the 5 second bootstrap interval.
        await waitFor(() => expect(environment(US_EAST)).toEqual(healthy), {
          timeout: 3_000,
        });
      },
    );

    it.each([
      ["is created", creatingRegionResponse],
      ["boots", bootingRegionResponse],
    ])(
      "leaves a healthy region to the full poll while another %s",
      async (_name, spinningUpResponse) => {
        const requests = serveRegions((regionId) =>
          regionId === US_EAST ? enabledRegionResponse() : spinningUpResponse(),
        );
        await renderPolling();

        await act(() => delay(2_500));

        expect(requests[EU_WEST]).toBeGreaterThanOrEqual(3);
        expect(requests[US_EAST]).toBe(1);
        expect(environment(US_EAST)).toEqual(healthy);
      },
    );

    it("stops polling a new environment every second once it is healthy", async () => {
      serveRegions(creatingRegionResponse);
      await renderPolling();
      const requests = serveRegions(() => enabledRegionResponse());
      await waitFor(() => expect(environment(EU_WEST)).toEqual(healthy), {
        timeout: 3_000,
      });
      const requestsWhenHealthy = { ...requests };

      await act(() => delay(2_500));

      expect(requests).toEqual(requestsWhenHealthy);
    });

    it("leaves an environment that is still starting after two minutes to the full poll", async () => {
      vi.useFakeTimers({
        toFake: ["setTimeout", "clearTimeout", "setInterval", "clearInterval"],
        shouldAdvanceTime: true,
      });
      const requests = serveRegions(creatingRegionResponse);
      await renderPolling();
      // Steps the clock a second at a time and lets each request finish.
      const advanceSeconds = async (seconds: number) => {
        for (let second = 0; second < seconds; second++) {
          await act(async () => {
            await vi.advanceTimersByTimeAsync(1_000);
            await new Promise((resolve) => setImmediate(resolve));
          });
        }
      };
      try {
        await advanceSeconds(150);
        const requestsAfterSpinUp = requests[US_EAST];
        expect(requestsAfterSpinUp).toBeGreaterThan(100);

        await advanceSeconds(20);

        // The full poll asks every 5 seconds while no environment is healthy.
        expect(requests[US_EAST] - requestsAfterSpinUp).toBeLessThanOrEqual(5);
      } finally {
        vi.useRealTimers();
      }
    });

    it("keeps a user without a saved region in the first region while another boots", async () => {
      resetStore();
      window.localStorage.removeItem(SELECTED_REGION_KEY);
      const requests = serveRegions((regionId) =>
        regionId === US_EAST
          ? enabledRegionResponse()
          : bootingRegionResponse(),
      );
      const store = getStore();
      renderHook(
        () => {
          usePollEnvironmentHealth({
            intervalMs: 30_000,
            canAccessDatabase: true,
          });
          useWatchSpinningUpEnvironments({ canAccessDatabase: true });
          useSetInitialRegion();
        },
        { wrapper: await createProviderWrapper({ store }) },
      );
      await waitFor(async () => {
        expect(await store.get(currentRegionIdAtom)).toBe(defaultRegionId);
      });

      await act(() => delay(1_500));

      expect(requests[EU_WEST]).toBeGreaterThanOrEqual(2);
      expect(await store.get(currentRegionIdAtom)).toBe(defaultRegionId);
      expect([...(store.get(environmentsWithHealth)?.keys() ?? [])]).toEqual([
        US_EAST,
        EU_WEST,
      ]);
    });

    it("ignores a full poll's late result after the environment became healthy", async () => {
      serveRegions((regionId) =>
        regionId === US_EAST
          ? creatingRegionResponse()
          : enabledRegionResponse(),
      );
      const { result } = await renderPolling();
      expect(environment(US_EAST)).toEqual(creatingEnvironment);

      // The full poll asks about us-east-1 first, and its answer arrives after
      // the watcher has seen the environment healthy.
      let lateAnswerSent = false;
      serveRegions(() => enabledRegionResponse());
      server.use(
        http.get(
          "*/api/region/aws/us-east-1",
          async () => {
            await delay(1_500);
            lateAnswerSent = true;
            return creatingRegionResponse();
          },
          { once: true },
        ),
      );
      void result.current.queryClient.refetchQueries({
        queryKey: environmentQueryKeys.allEnvironmentHealth(),
      });

      await waitFor(() => expect(environment(US_EAST)).toEqual(healthy), {
        timeout: 1_400,
      });
      const statesAfterHealthy = recordStates(US_EAST);
      await waitFor(() => expect(lateAnswerSent).toBe(true), {
        timeout: 3_000,
      });
      await act(() => delay(100));

      expect(statesAfterHealthy).not.toContain("creating");
      expect(environment(US_EAST)).toEqual(healthy);
    });

    it("ignores the watcher's late result after a full poll saw the environment healthy", async () => {
      // The watcher's first request about us-east-1 answers late.
      let regionRequests = 0;
      let lateAnswerSent = false;
      server.use(
        http.get("*/api/region/aws/us-east-1", async () => {
          regionRequests += 1;
          if (regionRequests === 1) return creatingRegionResponse();
          if (regionRequests === 2) {
            await delay(1_000);
            lateAnswerSent = true;
            return creatingRegionResponse();
          }
          return enabledRegionResponse();
        }),
        http.get("*/api/region/aws/eu-west-1", () => enabledRegionResponse()),
        successfulHealthCheckResponse,
      );
      const { result } = await renderPolling();
      await waitFor(() => expect(regionRequests).toBe(2));

      await act(() =>
        result.current.queryClient.refetchQueries({
          queryKey: environmentQueryKeys.allEnvironmentHealth(),
        }),
      );
      expect(environment(US_EAST)).toEqual(healthy);
      const statesAfterHealthy = recordStates(US_EAST);
      await waitFor(() => expect(lateAnswerSent).toBe(true), {
        timeout: 3_000,
      });
      await act(() => delay(100));

      expect(statesAfterHealthy).not.toContain("creating");
      expect(environment(US_EAST)).toEqual(healthy);
    });

    it("watches a region as soon as the Console creates it next to a healthy one", async () => {
      let created = false;
      serveRegions((regionId) =>
        regionId === US_EAST || created
          ? enabledRegionResponse()
          : new HttpResponse(null, { status: 204 }),
      );
      server.use(buildCreateRegionResponse());
      const { result } = await renderPolling();
      expect(environment(EU_WEST)).toEqual(disabledEnvironment);

      created = true;
      await act(() => result.current.createEnvironment.createRegion(EU_WEST));

      // Far shorter than the 30 second steady interval.
      await waitFor(() => expect(environment(EU_WEST)).toEqual(healthy), {
        timeout: 3_000,
      });
    });
  });
});
