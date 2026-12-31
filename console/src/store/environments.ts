// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import * as Sentry from "@sentry/react";
import {
  useQuery,
  useQueryClient,
  useSuspenseQuery,
} from "@tanstack/react-query";
import { add, Duration, formatDuration, sub } from "date-fns";
import { millisecondsInSecond } from "date-fns/constants";
import deepEqual from "fast-deep-equal";
import { atom, useAtom, useAtomValue, useSetAtom } from "jotai";
import { unwrap } from "jotai/utils";
import { atomFamily } from "jotai-family";
import { sql } from "kysely";
import { PostgresError } from "pg-error-enum";
import React from "react";
import { gte as semverGte, parse as semverParse, SemVer } from "semver";

import { buildGlobalQueryKey } from "~/api/buildQueryKeySchema";
import { DeploymentPhase, getRegion, RegionInfo } from "~/api/cloudGlobalApi";
import {
  CATALOG_SERVER_CLUSTER,
  executeSql,
  queryBuilder,
} from "~/api/materialize";
import MaterializeErrorCode from "~/api/materialize/errorCodes";
import NetworkPolicyError from "~/api/materialize/NetworkPolicyError";
import { OpenApiFetchError } from "~/api/OpenApiFetchError";
import { AppConfig } from "~/config/AppConfig";
import { appConfigAtom } from "~/config/store";
import { getStore, loadable } from "~/jotai";
import {
  getRegionId,
  preferredCloudRegion,
  regionIdToSlug,
  SELECTED_REGION_KEY,
} from "~/store/cloudRegions";
import { assert, isApiError } from "~/util";
import { DbVersion, parseDbVersion } from "~/version/api";

import storageAvailable from "../utils/storageAvailable";
import { CloudRegion, cloudRegionsSelector } from "./cloudRegions";

/** Details about errors fetching environment health. */
export interface EnvironmentError {
  message: string;
  details?: OpenApiFetchError | Error;
}

/**
 * The health of an environment.
 *
 * pending - we have yet to run a health check, in practice this should never end up in
 * jotai state.
 * booting - the environment is created and assigned TLS certs, but environmentd is not
 * resolvable via DNS.
 * healthy - we have successfully executed a sql query against the environment.
 * crashed - no successful health check for a specified max duration since it was created.
 */
export type EnvironmentHealth = EnvironmentStatus["health"];

/**
 * The state of an environment. Only "enabled" and "creating" environments have a status property.
 *
 * disabled - the region is disabled, or we have never reached the region api (this it the default state)
 * unknown - we failed to get a response back
 * creating - we got a success response fom the enable region endpoint
 * enabled - the region is created, though it may not be healthy
 */
export type EnvironmentState = Environment["state"];

/** Represents an environment we didn't get a response for. */
export interface UnknownEnvironment {
  state: "unknown";
  errors: EnvironmentError[];
}

/** Represents an environment that is known to be disabled. */
export interface DisabledEnvironment {
  state: "disabled";
  errors: EnvironmentError[];
}

export interface HealthyStatus {
  health: "healthy";
  version: DbVersion;
  errors: EnvironmentError[];
}

export interface UnhealthyStatus {
  health: "crashed";
  errors: EnvironmentError[];
}

export interface BootingStatus {
  health: "booting";
  errors: EnvironmentError[];
}

export interface PendingStatus {
  health: "pending";
  errors: EnvironmentError[];
}

export interface BlockedStatus {
  health: "blocked";
  errors: EnvironmentError[];
}

export type EnvironmentStatus =
  | HealthyStatus
  | UnhealthyStatus
  | BootingStatus
  | PendingStatus
  | BlockedStatus;

/**
 * Represents an environment that is known to be starting up.
 *
 * Environments are in this state until their TLS certs are created, which can take quite
 * a while.
 */
export interface CreatingEnvironment {
  state: "creating";
  /** How far the rollout has got, when the region API says. */
  deploymentPhase?: DeploymentPhase;
  errors: EnvironmentError[];
}

/** Represents an environment that is known to exist. */
export interface EnabledEnvironment extends RegionInfo {
  sqlAddress: string;
  httpAddress: string;
  state: "enabled";
  status: EnvironmentStatus;
  /**
   * How far the rollout has got, when the region API says. Only for showing
   * progress: an upgrade goes through the same phases while the environment
   * stays usable, so `status` says whether it is healthy.
   */
  deploymentPhase?: DeploymentPhase;
  errors: EnvironmentError[];
}

export type Environment = UnknownEnvironment | LoadedEnvironment;

export type LoadedEnvironment =
  DisabledEnvironment | CreatingEnvironment | EnabledEnvironment;

export const maybeEnvironmentForRegion = atomFamily(
  ({ regionId }: { regionId: string | undefined }) =>
    atom((get) => {
      if (regionId) {
        const environments = get(environmentsWithHealth);
        return environments?.get(regionId);
      } else {
        return undefined;
      }
    }),
  deepEqual,
);

export const fetchEnvironmentsWithHealth = async ({
  cloudRegions,
  appConfig,
  canAccessDatabase,
}: {
  cloudRegions: Map<string, CloudRegion>;
  appConfig: AppConfig;
  canAccessDatabase: boolean;
}) => {
  const result = new Map<string, Environment>();

  if (appConfig.mode === "self-managed") {
    const status = await fetchEnvironmentHealth({
      httpAddress: appConfig.environmentdConfig.environmentdHttpAddress,
      resolvable: true,
      enabledAt: fakeEnabledAt.toString(),
    });
    result.set(
      appConfig.environmentdConfig.regionId,
      buildFakeEnabledEnvironment({
        httpAddress: appConfig.environmentdConfig.environmentdHttpAddress,
        status,
      }),
    );
    return result;
  }

  if (appConfig.environmentdConfigOverride) {
    const status = await fetchEnvironmentHealth({
      httpAddress: appConfig.environmentdConfigOverride.environmentdHttpAddress,
      resolvable: true,
      enabledAt: fakeEnabledAt.toString(),
    });
    result.set(
      appConfig.environmentdConfigOverride.regionId,
      buildFakeEnabledEnvironment({
        httpAddress:
          appConfig.environmentdConfigOverride.environmentdHttpAddress,
        status,
      }),
    );
    return result;
  }

  for (const region of cloudRegions.values()) {
    const regionId = getRegionId(region);
    // Users without database access, such as Billing Admins, can't use a
    // region, and the region API rejects them.
    if (!canAccessDatabase) {
      result.set(regionId, { state: "disabled", errors: [] });
      continue;
    }
    await Sentry.startSpan(
      {
        name: "fetch-environment-health",
        op: "http.client",
        attributes: { region: regionId },
      },
      async () => {
        try {
          const { data: regionResult } = await getRegion(
            region.provider,
            region.region,
          );
          const regionInfo =
            "regionInfo" in regionResult && regionResult.regionInfo;
          const regionState =
            "regionState" in regionResult && regionResult.regionState;
          // Left off the environment when the API has no phase to report.
          const deploymentPhase =
            ("deploymentPhase" in regionResult &&
              regionResult.deploymentPhase) ||
            undefined;
          if (regionState === "enablement-pending") {
            const envResult: CreatingEnvironment = {
              state: "creating",
              ...(deploymentPhase && { deploymentPhase }),
              errors: [],
            };
            result.set(regionId, envResult);
          }
          if (
            regionState === "disabled" ||
            regionState === "deletion-pending" ||
            regionState === "soft-deleted"
          ) {
            const envResult: DisabledEnvironment = {
              state: "disabled",
              errors: [],
            };
            result.set(regionId, envResult);
          }
          if (regionInfo) {
            const { sqlAddress, httpAddress } = regionInfo;
            if (sqlAddress && httpAddress) {
              const envResult: EnabledEnvironment = {
                ...regionInfo,
                sqlAddress,
                httpAddress,
                state: "enabled",
                status: { health: "pending", errors: [] },
                ...(deploymentPhase && { deploymentPhase }),
                errors: [],
              };
              result.set(regionId, envResult);
            } else {
              // The global API omits addresses for BYOC environments, and the
              // console can't connect without them.
              result.set(regionId, {
                state: "unknown",
                errors: [{ message: "Region has no connection details" }],
              });
            }
          }
        } catch (error) {
          if (isApiError(error) && error.status === 404) {
            result.set(regionId, {
              state: "unknown",
              errors: [
                {
                  message: "Get region failed",
                  details: error as Error,
                },
              ],
            });
          } else {
            result.set(regionId, {
              state: "unknown",
              errors: [
                {
                  message: "Get region failed",
                  details: error as Error,
                },
              ],
            });
          }
        }
        const envResult = result.get(regionId);
        if (envResult && "httpAddress" in envResult && envResult.httpAddress) {
          const health = await fetchEnvironmentHealth(envResult);
          result.set(regionId, {
            ...envResult,
            status: health,
          });
        }
      },
    );
  }
  return result;
};

export type EnvironmentsWithHealth = Map<string, Environment>;
export const environmentsWithHealth = atom<EnvironmentsWithHealth | undefined>(
  undefined,
);

export const updateEnviromentState = (
  previous: Environment | undefined,
  next: Environment,
) => {
  if (!previous) return next;
  if (
    isEnvironmentReady(previous) &&
    next.state === "enabled" &&
    next.status.health === "booting"
  ) {
    // Error states during the `maxBootDuration` always come back as "booting", so if we
    // were previously healthy, ignore the error so we don't show the booting state again.
    return previous;
  }
  if (next.state === "unknown") {
    // If we get an unknown response, add the errors, but don't update the state, so we
    // can still make queries
    return {
      ...previous,
      errors: next.errors,
    };
  }
  return next;
};

export const environmentQueryKeys = {
  allEnvironmentHealth: () =>
    [buildGlobalQueryKey("environmentHealth")] as const,
  environmentHealth: (cloudRegions: Map<string, CloudRegion>) =>
    [...environmentQueryKeys.allEnvironmentHealth(), cloudRegions] as const,
  environmentSpinUp: (regionIds: string[]) =>
    [buildGlobalQueryKey("environmentSpinUp"), regionIds] as const,
};

/**
 * Merge fresh poll results into the previous map via updateEnviromentState
 * (preserves healthy state across transient booting/unknown blips). Skips the
 * write when nothing changed so atom subscribers don't re-render on every
 * poll tick.
 */
export const mergeEnvironmentsWithHealth = atom(
  null,
  (get, set, next: EnvironmentsWithHealth) => {
    const previous = get(environmentsWithHealth);
    if (!previous) {
      set(environmentsWithHealth, next);
      return;
    }

    let changed = false;
    const merged = new Map<string, Environment>();
    for (const [regionId, fresh] of next) {
      const prev = previous.get(regionId);
      const updated = updateEnviromentState(prev, fresh);
      merged.set(regionId, updated);
      if (!changed && !deepEqual(prev, updated)) {
        changed = true;
      }
    }

    if (!changed) return;
    set(environmentsWithHealth, merged);
  },
);

/** Applies poll results for some regions and keeps the rest of the map. */
export const mergeSpinningUpEnvironments = atom(
  null,
  (get, set, polled: EnvironmentsWithHealth) => {
    const previous = get(environmentsWithHealth);
    if (!previous) return;
    set(
      mergeEnvironmentsWithHealth,
      new Map(
        [...previous].map(([regionId, environment]) => [
          regionId,
          polled.get(regionId) ?? environment,
        ]),
      ),
    );
  },
);

/** Records a successful enable region request ahead of the next poll. */
export const markRegionCreating = atom(null, (get, set, regionId: string) => {
  const previous = get(environmentsWithHealth);
  if (previous?.get(regionId)?.state !== "disabled") return;
  set(
    environmentsWithHealth,
    new Map(previous).set(regionId, { state: "creating", errors: [] }),
  );
});

// Interval used while bootstrapping, before any environment is healthy.
const BOOTSTRAP_POLL_INTERVAL_MS = 5_000;

/** True once every enabled environment is healthy. */
const allEnvironmentsHealthy = (environments?: EnvironmentsWithHealth) => {
  const enabled = [...(environments?.values() ?? [])].filter(
    (env): env is EnabledEnvironment => env.state === "enabled",
  );
  return (
    enabled.length > 0 && enabled.every((e) => e.status.health === "healthy")
  );
};

/**
 * Polls for region information and environment health.
 */
export const usePollEnvironmentHealth = (options: {
  intervalMs: number;
  canAccessDatabase: boolean;
}) => {
  const { canAccessDatabase } = options;
  const mergeEnvironments = useSetAtom(mergeEnvironmentsWithHealth);
  const cloudRegions = useAtomValue(cloudRegionsSelector);
  const appConfig = useAtomValue(appConfigAtom);

  // appConfig is intentionally excluded from queryKey — appConfig.consoleUrl
  // is a live window.location reference that changes on every navigation,
  // which would mint a new cache key on each route change and cause
  // useSuspenseQuery to re-throw. mergeEnvironments is a stable useSetAtom
  // reference.
  // eslint-disable-next-line @tanstack/query/exhaustive-deps
  useSuspenseQuery<EnvironmentsWithHealth>({
    queryKey: [
      ...environmentQueryKeys.environmentHealth(cloudRegions),
      canAccessDatabase,
    ],
    // Back off to the slower interval once healthy; a steady environment is
    // already proven reachable, so frequent health checks just burn connection
    // slots. Poll fast until then so bootstrap transitions surface promptly.
    refetchInterval: (query) =>
      !canAccessDatabase
        ? false
        : allEnvironmentsHealthy(query.state.data)
          ? options.intervalMs
          : BOOTSTRAP_POLL_INTERVAL_MS,
    queryFn: async ({ signal }) => {
      return Sentry.startSpan(
        {
          name: "poll-environment-health",
          op: "http.client",
          attributes: { polled: true },
        },
        async () => {
          const result = await fetchEnvironmentsWithHealth({
            cloudRegions,
            appConfig,
            canAccessDatabase,
          });
          // The spin-up watcher cancels this poll when it sees a region become
          // ready, because a response from before that would undo it.
          if (!signal.aborted) mergeEnvironments(result);
          return result;
        },
      );
    },
  });
};

// Interval used for a region whose environment is being created or is booting.
// Every tick waited here delays showing a new environment as ready.
const SPIN_UP_POLL_INTERVAL_MS = millisecondsInSecond;

// A normal start takes well under two minutes of polls. One still going after
// that is likely stuck, so it is left to usePollEnvironmentHealth.
const SPIN_UP_MAX_POLLS = 120;

const isSpinningUp = (environment: Environment) =>
  environment.state === "creating" ||
  (environment.state === "enabled" && environment.status.health === "booting");

/**
 * Polls the regions whose environment is being created or is booting, so a new
 * environment shows as ready without waiting for usePollEnvironmentHealth.
 */
export const useWatchSpinningUpEnvironments = (options: {
  canAccessDatabase: boolean;
}) => {
  const { canAccessDatabase } = options;
  const queryClient = useQueryClient();
  const mergeSpinningUp = useSetAtom(mergeSpinningUpEnvironments);
  const cloudRegions = useAtomValue(cloudRegionsSelector);
  const appConfig = useAtomValue(appConfigAtom);
  const environments = useAtomValue(environmentsWithHealth);
  const spinningUpRegionIds = [...(environments ?? [])]
    .filter(([_regionId, environment]) => isSpinningUp(environment))
    .map(([regionId]) => regionId);

  // appConfig is excluded from the key for the reason given in
  // usePollEnvironmentHealth.
  // eslint-disable-next-line @tanstack/query/exhaustive-deps
  useQuery({
    queryKey: environmentQueryKeys.environmentSpinUp(spinningUpRegionIds),
    enabled: canAccessDatabase && spinningUpRegionIds.length > 0,
    // Dropping the query once nothing is spinning up restarts the poll count
    // for the next environment.
    gcTime: 0,
    refetchInterval: (query) =>
      query.state.dataUpdateCount < SPIN_UP_MAX_POLLS
        ? SPIN_UP_POLL_INTERVAL_MS
        : false,
    queryFn: async ({ signal }) => {
      const polled = await fetchEnvironmentsWithHealth({
        cloudRegions: new Map(
          [...cloudRegions].filter(([regionId]) =>
            spinningUpRegionIds.includes(regionId),
          ),
        ),
        appConfig,
        canAccessDatabase,
      });
      // React Query aborts this fetch when the set of regions changes, which
      // means another poll has already moved one of them on.
      if (signal.aborted) return polled;
      if ([...polled.values()].some(isEnvironmentReady)) {
        await queryClient.cancelQueries({
          queryKey: environmentQueryKeys.allEnvironmentHealth(),
        });
      }
      mergeSpinningUp(polled);
      return polled;
    },
  });
};

const loadableEnvironmentsWithHealth = loadable(environmentsWithHealth);
/**
 * Returns a map of regions and environment metadata.
 *
 * Throws a promise to trigger suspense if the data isn't available yet.
 */
export const useEnvironmentsWithHealth = () => {
  const [environments] = useAtom(environmentsWithHealth);

  if (environments) return environments;

  throw new Promise<EnvironmentsWithHealth>((resolve) => {
    const interval = setInterval(() => {
      const envLoadable = getStore().get(loadableEnvironmentsWithHealth);
      const map =
        envLoadable.state === "hasData" ? envLoadable.data : undefined;
      if (map) {
        clearInterval(interval);
        resolve(map);
      }
    }, 50);
  });
};

const defaultTimeout = 10_000; // 10 seconds
const maxBootDuration = { minutes: 15 };

/** Whether an environment enabled at `enabledAt` is still within its boot grace window. */
function withinBootWindow(
  enabledAt: EnabledEnvironment["enabledAt"],
  maxBoot: Duration,
) {
  return new Date() <= add(new Date(enabledAt), maxBoot);
}
// A made up enabled at time only used during impersonation and self-managed,
// since we don't know when the environment was enabled.
const fakeEnabledAt = sub(new Date(), {
  minutes: maxBootDuration.minutes + 1,
});

/**
 * Builds a fake enabled environment for self-managed and impersonation.
 */

function buildFakeEnabledEnvironment({
  httpAddress,
  status,
}: {
  httpAddress: string;
  status: EnvironmentStatus;
}): EnabledEnvironment {
  return {
    httpAddress,
    sqlAddress: "",
    resolvable: true,
    // No real Kubernetes condition to report for a fabricated environment.
    upToDate: "True",
    // A made up enabled at time only used during impersonation and self-managed,
    // since we don't know when the environment was enabled.
    enabledAt: fakeEnabledAt.toString(),
    state: "enabled",
    status,
    errors: [],
  };
}

const selectVersionQuery = sql`SELECT mz_version()`.compile(queryBuilder);

const BLOCKED_ERROR_CODES: Set<MaterializeErrorCode | PostgresError> = new Set([
  MaterializeErrorCode.ORGANIZATION_BLOCKED,
  MaterializeErrorCode.NETWORK_POLICY_SESSION_DENIED,
]);

export const fetchEnvironmentHealth = async (
  environment: {
    httpAddress: EnabledEnvironment["httpAddress"];
    resolvable: EnabledEnvironment["resolvable"];
    enabledAt: EnabledEnvironment["enabledAt"];
  },
  timeoutMs: number = defaultTimeout,
  maxBoot: Duration = maxBootDuration,
): Promise<EnvironmentStatus> => {
  // Determine if the environment is healthy by issuing a basic SQL query.
  const controller = new AbortController();
  const timeout = setTimeout(() => controller.abort(), timeoutMs);
  let version: DbVersion | undefined = undefined;
  try {
    if (!environment.resolvable) {
      throw new Error(`Environment unresolvable`);
    }
    const result = await executeSql(
      environment.httpAddress,
      {
        queries: [
          {
            query: selectVersionQuery.sql,
            params: selectVersionQuery.parameters as string[],
          },
        ],
        cluster: CATALOG_SERVER_CLUSTER,
      },
      { signal: controller.signal },
    );
    if ("errorMessage" in result) {
      const errors: EnvironmentError[] = [];
      if ("code" in result && BLOCKED_ERROR_CODES.has(result.code)) {
        if (
          result.code === MaterializeErrorCode.NETWORK_POLICY_SESSION_DENIED
        ) {
          errors.push({
            message: "Environment blocked",
            details: new NetworkPolicyError(result.code, result.detail),
          });
        }
        return {
          health: "blocked",
          errors,
        };
      }
      // A fresh environmentd can respond with errors before it has fully
      // initialized, so a SQL-level error gets the same boot-window grace
      // as an unreachable environment. Reporting "crashed" here would count
      // as ready (isEnvironmentReady) and route users into a console that
      // cannot serve queries yet.
      if (withinBootWindow(environment.enabledAt, maxBoot)) {
        return { health: "booting", errors: [] };
      }
      errors.push({
        message: "Environmentd health check failed",
      });
      errors.push({
        message: result.errorMessage,
      });
      return { health: "crashed", errors };
    } else {
      const versionString = result.results[0].rows[0][0] as string;
      version = parseDbVersion(versionString);
      return { health: "healthy", version, errors: [] };
    }
  } catch (e) {
    if (!withinBootWindow(environment.enabledAt, maxBoot)) {
      const errors: EnvironmentError[] = [];
      errors.push({
        message: `Environment not resolvable for more than ${formatDuration(
          maxBoot,
        )} after creation`,
        details: e as Error,
      });
      return { health: "crashed", errors };
    } else {
      return { health: "booting", errors: [] };
    }
  } finally {
    clearTimeout(timeout);
  }
};

export const environmentErrors = (env: Environment): EnvironmentError[] => {
  switch (env.state) {
    case "disabled":
      return env.errors;
    case "enabled":
      switch (env.status.health) {
        case "crashed":
          return env.status.errors;
      }
  }
  return [];
};

const MAX_INITIAL_HEALTH_CHECK_WAIT_MS = 10_000;
const INITIAL_HEALTHCHECK_INTERVAL_MS = 10;
/**
 * Waits for initial health checks, then returns current environments with health.
 */
const environmentsWithHealthLoaded = atom(async (get) => {
  const environments = get(environmentsWithHealth);
  if (environments) return environments;

  return new Promise<EnvironmentsWithHealth>((resolve, reject) => {
    let waited = 0;
    const timeout = setInterval(() => {
      if (waited > MAX_INITIAL_HEALTH_CHECK_WAIT_MS) {
        reject(
          `Failed to get environmentsWithHealth for ${
            MAX_INITIAL_HEALTH_CHECK_WAIT_MS / 1000
          } seconds`,
        );
        clearInterval(timeout);
      }
      const envs = getStore().get(environmentsWithHealth);
      if (envs) {
        clearInterval(timeout);
        resolve(envs);
      } else {
        waited += INITIAL_HEALTHCHECK_INTERVAL_MS;
      }
    }, INITIAL_HEALTHCHECK_INTERVAL_MS);
  });
});

/** Finds the default region based their stored preference or the first enabled region. */
export const defaultRegionSelector = atom(async (get) => {
  const appConfig = get(appConfigAtom);

  if (appConfig.mode === "self-managed") {
    return appConfig.environmentdConfig.regionId;
  }

  if (appConfig.environmentdConfigOverride) {
    return appConfig.environmentdConfigOverride.regionId;
  }

  const cloudRegions = await get(cloudRegionsSelector);
  const environments = await get(environmentsWithHealthLoaded);
  const preferredRegion = await get(preferredCloudRegion);
  if (preferredRegion) return preferredRegion;

  // If they don't have a preference set, default to the first enabled region
  // and set that as the preference for future visits
  for (const [regionId, env] of environments.entries()) {
    if (env.state === "enabled") {
      if (storageAvailable("localStorage")) {
        window.localStorage.setItem(SELECTED_REGION_KEY, regionId);
      }
      return regionId;
    }
  }
  return cloudRegions.keys().next().value as string;
});

/**
 * This is a private atom that only exists because you cannot initialize an atom with an
 * async value.
 */
const _currentRegionIdAtom = atom<string | null>(null);

/**
 * Synchronous read-only atom for the current region ID.
 * Use this for store.sub() subscriptions which require a sync atom.
 * Returns null before initialization (unlike currentRegionIdAtom which falls back to default).
 */
export const currentRegionIdSyncAtom = atom((get) => get(_currentRegionIdAtom));

const resolvedDefaultRegion = unwrap(defaultRegionSelector);

/** The ID of the currently selected region. */
export const currentRegionIdAtom = atom(
  (get) => {
    const region = get(_currentRegionIdAtom);
    if (region) return region;
    // NOTE: Only a promise while the default region loads. A settled promise
    // still suspends a component that reads it for the first time, and
    // `loadable` reports it as loading.
    return get(resolvedDefaultRegion) ?? get(defaultRegionSelector);
  },
  (_get, set, newRegionId: string) => {
    set(_currentRegionIdAtom, newRegionId);
    if (storageAvailable("localStorage")) {
      window.localStorage.setItem(SELECTED_REGION_KEY, newRegionId);
    }
  },
);

export const currentRegionIdAtomLoadable = loadable(currentRegionIdAtom);

/** The state for the currently selected environment. */
export const currentEnvironmentState = atom((get) => {
  // Not async, so that components read it without suspending once the region
  // is known.
  const envs = get(environmentsWithHealth);
  const findEnvironment = (regionId: string) => envs?.get(regionId);
  const currentRegionId = get(currentRegionIdAtom);
  return typeof currentRegionId === "string"
    ? findEnvironment(currentRegionId)
    : currentRegionId.then(findEnvironment);
});

/** The current environment's http address */
export function useCurrentEnvironmentHttpAddress() {
  const currentEnvironment = useAtomValue(currentEnvironmentState);
  const httpAddress = React.useMemo(
    () =>
      currentEnvironment?.state === "enabled"
        ? currentEnvironment.httpAddress
        : "",
    [currentEnvironment],
  );
  return httpAddress;
}

export const useRegionSlug = () => {
  const [currentRegionId] = useAtom(currentRegionIdAtom);
  if (!currentRegionId) {
    throw new Error("currentRegionId not set.");
  }
  return regionIdToSlug(currentRegionId);
};

/**
 * Whether `environment`'s version is greater than or equal to `version`.
 * The tri-state return-value is true if the environment version
 * is greater than or equal to the supplied version,
 * false if it is less than the supplied version, and null
 * if it can't be found (because there is no environment or because the
 * environment is unhealthy).
 *
 * It is recommended to call this function with pre-release semver strings. For example,
 * `environmentMeetsVersion(environment, "0.55.0-dev")` will return true on v0.55.x and their
 * pre-release builds, but false on v0.54.x
 */
export const environmentMeetsVersion = (
  environment: Environment | undefined,
  version: string | SemVer,
): boolean | null => {
  const suppliedVersion = semverParse(version);
  assert(suppliedVersion);
  if (
    environment &&
    environment.state === "enabled" &&
    environment.status.health === "healthy"
  ) {
    const actualVersion = environment.status.version;
    return semverGte(actualVersion.crateVersion, suppliedVersion);
  }
  return null;
};

/**
 * Gate code on the current environment's version, see `environmentMeetsVersion`.
 *
 * It answers for the environment of the latest render. Code that runs inside a
 * store subscription, before React re-renders, must call
 * `environmentMeetsVersion` with the environment it reads from the store.
 */
export const useEnvironmentGate = (
  version: string | SemVer,
): boolean | null => {
  const [environment] = useAtom(currentEnvironmentState);
  return environmentMeetsVersion(environment, version);
};

/**
 * Whether the Console runs against the Materialize Emulator. A self-managed
 * install through the operator's Helm chart reports the chart's version in
 * `mz_version()`, and the emulator reports none. False until the environment
 * is healthy.
 */
export const useIsEmulator = () => {
  const appConfig = useAtomValue(appConfigAtom);
  const [environment] = useAtom(currentEnvironmentState);
  return (
    appConfig.mode === "self-managed" &&
    environment?.state === "enabled" &&
    environment.status.health === "healthy" &&
    environment.status.version.helmChartVersion === undefined
  );
};

/** The number of enabled environments. */
export const numEnabledEnvironmentsState = atom<number | undefined>((get) => {
  const envs = get(environmentsWithHealth);
  if (!envs) return undefined;
  return Array.from(envs.values()).filter((env) => env.state === "enabled")
    .length;
});

/** The number of environments that are not disabled. */
export const numTotalEnvironmentsState = atom<number | undefined>((get) => {
  const envs = get(environmentsWithHealth);
  if (!envs) return undefined;
  // Include `unknown` here as this is used to limit how many concurrent
  // environments a customer may have
  return Array.from(envs.values()).filter((env) => env.state !== "disabled")
    .length;
});

export function isEnvironmentReady(environment?: Environment) {
  if (!environment) {
    return false;
  }

  return !(
    environment.state === "disabled" ||
    environment.state === "creating" ||
    environment.state === "unknown" ||
    (environment.state === "enabled" &&
      (environment.status.health === "booting" ||
        environment.status.health === "pending" ||
        environment.status.health === "blocked"))
  );
}
