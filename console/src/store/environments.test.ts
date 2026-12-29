// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { focusManager, useQueryClient } from "@tanstack/react-query";
import { act, renderHook, waitFor } from "@testing-library/react";
import { useAtomValue } from "jotai";
import { delay, http, HttpResponse } from "msw";

import { buildRegionQueryKey } from "~/api/buildQueryKeySchema";
import NetworkPolicyError from "~/api/materialize/NetworkPolicyError";
import { buildCloudRegionsReponse } from "~/api/mocks/cloudGlobalApiHandlers";
import {
  buildEnabledRegionReponse,
  buildNetworkErrorRegionResponse,
  buildPendingRegionResponse,
  buildServerErrorRegionResponse,
} from "~/api/mocks/cloudRegionApiHandlers";
import {
  badRequestHandler,
  successfulHealthCheckResponse,
} from "~/api/mocks/materializeHandlers";
import { SelfManagedAppConfig } from "~/config/AppConfig";
import { appConfigAtom } from "~/config/store";
import { useSetInitialRegion } from "~/hooks/useSetInitialRegion";
import { getStore, resetStore } from "~/jotai";
import {
  createProviderWrapper,
  defaultRegionId,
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
  Environment,
  EnvironmentError,
  environmentMeetsVersion,
  EnvironmentsWithHealth,
  environmentsWithHealth,
  fetchEnvironmentHealth,
  regionPollIntervalMs,
  usePollEnvironmentHealth,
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

  describe("regionPollIntervalMs", () => {
    const now = new Date().toISOString();
    const threeMinutesAgo = new Date(Date.now() - 3 * 60_000).toISOString();
    const withHealth = (
      health: "healthy" | "booting" | "crashed",
      enabledAt = now,
    ): EnabledEnvironment => ({
      ...enabledEnvironment,
      enabledAt,
      status:
        health === "healthy"
          ? { health, version: parseDbVersion("v0.99.0 (abc123)"), errors: [] }
          : { health, errors: [] },
    });

    it.each<[string, Environment, string | undefined, number]>([
      ["healthy", withHealth("healthy"), undefined, 30_000],
      ["creating, just seen", { state: "creating", errors: [] }, now, 1_000],
      [
        "creating, seen 3 minutes ago",
        { state: "creating", errors: [] },
        threeMinutesAgo,
        5_000,
      ],
      ["booting, just enabled", withHealth("booting"), undefined, 1_000],
      [
        "booting, enabled 3 minutes ago",
        withHealth("booting", threeMinutesAgo),
        undefined,
        5_000,
      ],
      ["crashed", withHealth("crashed"), undefined, 5_000],
      ["disabled", { state: "disabled", errors: [] }, undefined, 12_345],
      ["unknown", { state: "unknown", errors: [] }, undefined, 12_345],
    ])("%s", (_name, environment, creatingSince, expected) => {
      expect(
        regionPollIntervalMs({
          environment,
          creatingSince,
          steadyIntervalMs: 30_000,
          accountIntervalMs: 12_345,
        }),
      ).toBe(expected);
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

    it.each([
      ["being created", buildPendingRegionResponse("enablement-pending")],
      [
        "booting",
        buildEnabledRegionReponse({
          resolvable: false,
          enabledAt: new Date().toISOString(),
        }),
      ],
    ])(
      "picks up a healthy environment within seconds of it %s",
      async (_name, spinningUpResponse) => {
        server.use(spinningUpResponse);
        const store = getStore();
        renderHook(
          () =>
            usePollEnvironmentHealth({
              intervalMs: 30_000,
              canAccessDatabase: true,
            }),
          { wrapper: Wrapper },
        );
        // set focused, otherwise we won't poll
        act(() => store.set(isFocusedState, true));
        await waitFor(() => {
          expect(store.get(environmentsWithHealth)).toBeTruthy();
        });
        server.use(buildEnabledRegionReponse(), successfulHealthCheckResponse);
        // Shorter than the 5 second bootstrap interval.
        await waitFor(
          () => {
            expect(
              store.get(environmentsWithHealth)?.get("aws/us-east-1"),
            ).toEqual(
              expect.objectContaining({
                state: "enabled",
                status: expect.objectContaining({ health: "healthy" }),
              }),
            );
          },
          { timeout: 3_000 },
        );
      },
    );

    it("keeps polling a healthy region at the steady interval while another is created", async () => {
      const requests = { "us-east-1": 0, "eu-west-1": 0 };
      server.use(
        http.get("*/api/region/:cloudProvider/:region", ({ params }) => {
          const region = params.region as keyof typeof requests;
          requests[region] += 1;
          return region === "us-east-1"
            ? HttpResponse.json({
                regionState: "enabled",
                regionInfo: {
                  sqlAddress: enabledEnvironment.sqlAddress,
                  httpAddress: enabledEnvironment.httpAddress,
                  resolvable: true,
                  upToDate: "True",
                  enabledAt: "2022-11-11T00:20:14Z",
                },
              })
            : HttpResponse.json({ regionState: "enablement-pending" });
        }),
        successfulHealthCheckResponse,
      );
      const store = getStore();
      renderHook(
        () =>
          usePollEnvironmentHealth({
            intervalMs: 30_000,
            canAccessDatabase: true,
          }),
        { wrapper: Wrapper },
      );
      await waitFor(() => {
        expect(store.get(environmentsWithHealth)).toBeTruthy();
      });
      await act(() => new Promise((resolve) => setTimeout(resolve, 2_500)));

      expect(requests["eu-west-1"]).toBeGreaterThanOrEqual(2);
      expect(requests["us-east-1"]).toBe(1);
      expect(store.get(environmentsWithHealth)?.get("aws/us-east-1")).toEqual(
        expect.objectContaining({
          status: expect.objectContaining({ health: "healthy" }),
        }),
      );
    });

    const healthyRegionResponse = (enabledAt = "2022-11-11T00:20:14Z") =>
      HttpResponse.json({
        regionState: "enabled",
        regionInfo: {
          sqlAddress: enabledEnvironment.sqlAddress,
          httpAddress: enabledEnvironment.httpAddress,
          resolvable: true,
          upToDate: "True",
          enabledAt,
        },
      });

    /** Serves each region from `respond` and counts requests per region. */
    const countRegionRequests = (respond: (region: string) => Response) => {
      const requests: Record<string, number> = {};
      server.use(
        http.get("*/api/region/:cloudProvider/:region", ({ params }) => {
          const region = params.region as string;
          requests[region] = (requests[region] ?? 0) + 1;
          return respond(region);
        }),
        successfulHealthCheckResponse,
      );
      return requests;
    };

    const pollFor = async (ms: number) => {
      const store = getStore();
      renderHook(
        () =>
          usePollEnvironmentHealth({
            intervalMs: 30_000,
            canAccessDatabase: true,
          }),
        { wrapper: Wrapper },
      );
      await waitFor(() => {
        expect(store.get(environmentsWithHealth)).toBeTruthy();
      });
      await act(() => new Promise((resolve) => setTimeout(resolve, ms)));
    };

    it("keeps polling a healthy region at the steady interval while another boots", async () => {
      const requests = countRegionRequests((region) =>
        region === "us-east-1"
          ? healthyRegionResponse()
          : HttpResponse.json({
              regionState: "enabled",
              regionInfo: {
                sqlAddress: enabledEnvironment.sqlAddress,
                httpAddress: enabledEnvironment.httpAddress,
                resolvable: false,
                upToDate: "True",
                enabledAt: new Date().toISOString(),
              },
            }),
      );

      await pollFor(2_500);

      expect(requests["eu-west-1"]).toBeGreaterThanOrEqual(2);
      expect(requests["us-east-1"]).toBe(1);
    });

    it("keeps a user without a saved region in the first region while another boots", async () => {
      resetStore();
      window.localStorage.removeItem(SELECTED_REGION_KEY);
      const requests = countRegionRequests((region) =>
        region === "us-east-1"
          ? healthyRegionResponse()
          : HttpResponse.json({
              regionState: "enabled",
              regionInfo: {
                sqlAddress: enabledEnvironment.sqlAddress,
                httpAddress: enabledEnvironment.httpAddress,
                resolvable: false,
                upToDate: "True",
                enabledAt: new Date().toISOString(),
              },
            }),
      );
      const store = getStore();
      renderHook(
        () => {
          usePollEnvironmentHealth({
            intervalMs: 30_000,
            canAccessDatabase: true,
          });
          useSetInitialRegion();
        },
        { wrapper: await createProviderWrapper({ store }) },
      );
      await waitFor(async () => {
        expect(await store.get(currentRegionIdAtom)).toBe(defaultRegionId);
      });

      await act(() => delay(1_500));

      expect(requests["eu-west-1"]).toBeGreaterThanOrEqual(2);
      expect(await store.get(currentRegionIdAtom)).toBe(defaultRegionId);
    });

    it("polls an environment booting for longer than the spin-up window at the bootstrap interval", async () => {
      const threeMinutesAgo = new Date(Date.now() - 3 * 60_000).toISOString();
      const requests = countRegionRequests(() =>
        HttpResponse.json({
          regionState: "enabled",
          regionInfo: {
            sqlAddress: enabledEnvironment.sqlAddress,
            httpAddress: enabledEnvironment.httpAddress,
            resolvable: false,
            upToDate: "True",
            enabledAt: threeMinutesAgo,
          },
        }),
      );

      await pollFor(2_500);

      expect(requests["us-east-1"]).toBe(1);
      expect(requests["eu-west-1"]).toBe(1);
    });

    it("polls a region without connection details at the steady interval next to a healthy one", async () => {
      const requests = countRegionRequests((region) =>
        region === "us-east-1"
          ? healthyRegionResponse()
          : HttpResponse.json({
              regionState: "enabled",
              regionInfo: { resolvable: true, upToDate: "True" },
            }),
      );

      // Longer than the 5 second bootstrap interval.
      await pollFor(6_000);

      expect(
        getStore().get(environmentsWithHealth)?.get("aws/eu-west-1"),
      ).toEqual(expect.objectContaining({ state: "unknown" }));
      expect(requests["eu-west-1"]).toBe(1);
      expect(requests["us-east-1"]).toBe(1);
    });

    it("checks every region after signing into another organization", async () => {
      const requests = countRegionRequests(() => healthyRegionResponse());
      const store = getStore();
      const { rerender } = renderHook(
        ({ organizationId }) =>
          usePollEnvironmentHealth({
            intervalMs: 30_000,
            canAccessDatabase: true,
            organizationId,
          }),
        { wrapper: Wrapper, initialProps: { organizationId: "org-a" } },
      );
      await waitFor(() => {
        expect(store.get(environmentsWithHealth)).toBeTruthy();
      });
      expect(requests).toEqual({ "us-east-1": 1, "eu-west-1": 1 });

      rerender({ organizationId: "org-b" });

      await waitFor(() => {
        expect(requests).toEqual({ "us-east-1": 2, "eu-west-1": 2 });
      });
    });

    it("checks every region when the tab regains focus", async () => {
      const requests = countRegionRequests(() => healthyRegionResponse());
      await pollFor(0);
      expect(requests).toEqual({ "us-east-1": 1, "eu-west-1": 1 });

      try {
        act(() => focusManager.setFocused(false));
        act(() => focusManager.setFocused(true));
        await waitFor(() => {
          expect(requests).toEqual({ "us-east-1": 2, "eu-west-1": 2 });
        });
      } finally {
        focusManager.setFocused(undefined);
      }
    });

    it("ignores a poll's late result after returning to the tab", async () => {
      countRegionRequests(() => healthyRegionResponse());
      await pollFor(0);
      const store = getStore();
      const euWest = () =>
        store.get(environmentsWithHealth)?.get("aws/eu-west-1");
      expect(euWest()).toEqual(
        expect.objectContaining({
          status: expect.objectContaining({ health: "healthy" }),
        }),
      );

      // The next request about eu-west-1 answers late with an older state.
      // It is the last region a poll checks, so the poll writes right after.
      let slowRequestStarted = false;
      let slowRequestAnswered = false;
      server.use(
        http.get(
          "*/api/region/:cloudProvider/eu-west-1",
          async () => {
            slowRequestStarted = true;
            await delay(500);
            slowRequestAnswered = true;
            return HttpResponse.json({ regionState: "enablement-pending" });
          },
          { once: true },
        ),
      );

      try {
        act(() => focusManager.setFocused(false));
        act(() => focusManager.setFocused(true));
        await waitFor(() => expect(slowRequestStarted).toBe(true));
        // Returning again while that request is pending starts a new poll.
        act(() => focusManager.setFocused(false));
        act(() => focusManager.setFocused(true));
        await waitFor(() => expect(slowRequestAnswered).toBe(true));
        await act(() => delay(100));
      } finally {
        focusManager.setFocused(undefined);
      }

      expect(euWest()).toEqual(
        expect.objectContaining({
          state: "enabled",
          status: expect.objectContaining({ health: "healthy" }),
        }),
      );
    });

    it("uses a self-managed health check that runs before its scheduled time", async () => {
      server.use(successfulHealthCheckResponse);
      const store = getStore();
      const { result } = renderHook(
        () => {
          usePollEnvironmentHealth({
            intervalMs: 30_000,
            canAccessDatabase: true,
          });
          return useQueryClient();
        },
        {
          wrapper: await createProviderWrapper({
            store,
            initializeState: ({ set }) =>
              set(appConfigAtom, new SelfManagedAppConfig()),
          }),
        },
      );
      await waitFor(() => {
        expect([
          ...(store.get(environmentsWithHealth)?.values() ?? []),
        ]).toEqual([
          expect.objectContaining({
            status: expect.objectContaining({ health: "healthy" }),
          }),
        ]);
      });

      server.use(
        http.post("*/api/sql", () => new HttpResponse(null, { status: 500 })),
      );
      await act(() => result.current.refetchQueries());

      expect([...(store.get(environmentsWithHealth)?.values() ?? [])]).toEqual([
        expect.objectContaining({
          status: expect.objectContaining({ health: "crashed" }),
        }),
      ]);
    });

    it("waits the full interval after a slow health check before the next poll", async () => {
      const threeMinutesAgo = new Date(Date.now() - 3 * 60_000).toISOString();
      const requests = countRegionRequests(() =>
        healthyRegionResponse(threeMinutesAgo),
      );
      server.use(
        http.post("*/api/sql", async () => {
          await delay(2_000);
          return new HttpResponse(null, { status: 500 });
        }),
      );

      // The next poll is due 5 seconds after the first one ends.
      await pollFor(3_500);

      expect(requests).toEqual({ "us-east-1": 1, "eu-west-1": 1 });
    });

    it("slows down once a new environment is healthy", async () => {
      server.use(buildPendingRegionResponse("enablement-pending"));
      const store = getStore();
      renderHook(
        () =>
          usePollEnvironmentHealth({
            intervalMs: 30_000,
            canAccessDatabase: true,
          }),
        { wrapper: Wrapper },
      );
      await waitFor(() => {
        expect(store.get(environmentsWithHealth)).toBeTruthy();
      });
      let requests = 0;
      server.use(
        http.get("*/api/region/:cloudProvider/:region", () => {
          requests += 1;
          return HttpResponse.json({
            regionState: "enabled",
            regionInfo: {
              sqlAddress: enabledEnvironment.sqlAddress,
              httpAddress: enabledEnvironment.httpAddress,
              resolvable: true,
              upToDate: "True",
              enabledAt: "2022-11-11T00:20:14Z",
            },
          });
        }),
        successfulHealthCheckResponse,
      );
      await waitFor(
        () => {
          expect(
            store.get(environmentsWithHealth)?.get("aws/us-east-1"),
          ).toEqual(
            expect.objectContaining({
              status: expect.objectContaining({ health: "healthy" }),
            }),
          );
        },
        { timeout: 3_000 },
      );
      const requestsWhenHealthy = requests;
      await act(() => new Promise((resolve) => setTimeout(resolve, 2_500)));

      expect(requests).toBe(requestsWhenHealthy);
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
});
