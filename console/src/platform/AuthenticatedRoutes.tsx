// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { useAtom } from "jotai";
import React from "react";
import {
  Navigate,
  Route,
  useLocation,
  useNavigate,
  useParams,
} from "react-router-dom";

import { AppPasswordRoutes } from "~/access/AppPasswordRoutes";
import { LicenseRoutes } from "~/access/license/LicenseRoutes";
import {
  hasDatabaseAccessPermission,
  hasInvoiceReadPermission,
  useMaybeCurrentOrganizationId,
} from "~/api/auth";
import { AppInitializer } from "~/components/AppInitializer";
import { AppConfigSwitch } from "~/config/AppConfigSwitch";
import { useAppConfig } from "~/config/useAppConfig";
import { getIsFronteggRoute } from "~/fronteggRoutes";
import { useFlags } from "~/hooks/useFlags";
import { BaseLayout } from "~/layouts/BaseLayout";
import { ShellLayout } from "~/layouts/ShellLayout";
import { ByocRoutes } from "~/platform/byoc/ByocRoutes";
import ClusterRoutes from "~/platform/clusters/ClusterRoutes";
import DeploymentsRoutes from "~/platform/deployments/DeploymentsRoutes";
import BlockedState from "~/platform/environment-not-ready/BlockedState";
import { EnvironmentNotReadyRoutes } from "~/platform/environment-not-ready/EnvironmentNotReadyRoutes";
import { EnvironmentOverviewRoutes } from "~/platform/environment-overview/EnvironmentOverviewRoutes";
import FreshnessRoutes from "~/platform/freshness/FreshnessRoutes";
import { MaintainedObjectsRoutes } from "~/platform/maintained-objects/MaintainedObjectsRoutes";
import { ObjectExplorerDetailRoutes } from "~/platform/object-explorer/ObjectExplorerDetailRoutes";
import { ObjectExplorerRoutes } from "~/platform/object-explorer/ObjectExplorerRoutes";
import QueryHistoryRoutes from "~/platform/query-history/QueryHistoryRoutes";
import RolesRoutes from "~/platform/roles/RolesRoutes";
import {
  environmentNotReadyPath,
  SHELL_SLUG as HOME_PAGE_SLUG,
  shellPath as homePagePath,
} from "~/platform/routeHelpers";
import QuakeConsole from "~/platform/shell/QuakeConsole";
import ShellRoutes from "~/platform/shell/ShellRoutes";
import { ShellWebsocketProvider } from "~/platform/shell/ShellWebsocketProvider";
import SourceRoutes from "~/platform/sources/SourceRoutes";
import SupportPage from "~/platform/support/SupportPage";
import { SentryRoutes } from "~/sentry";
import { regionIdToSlug, useRegionSlugToId } from "~/store/cloudRegions";
import {
  currentEnvironmentState,
  currentRegionIdAtom,
  defaultRegionSelector,
  isEnvironmentReady,
  useEnvironmentsWithHealth,
  useRegionSlug,
} from "~/store/environments";
import { useIsCurrentOrganizationBlocked } from "~/store/organization";
import { assert } from "~/util";

import UsageRoutes from "./billing/UsageRoutes";
import SinksList from "./sinks/SinksList";

const InternalRoutes = React.lazy(
  () => import("~/platform/internal/InternalRoutes"),
);

const UsageRoutesWrapper = () => {
  return (
    <AppConfigSwitch
      cloudConfigElement={({ runtimeConfig, appConfig }) => {
        // For impersonation, we don't have access to the user object and don't care about read permission.
        if (
          !runtimeConfig.isImpersonating &&
          !hasInvoiceReadPermission(runtimeConfig.user)
        ) {
          return <RedirectToHome />;
        }
        return (
          <BaseLayout>
            <UsageRoutes
              runtimeConfig={runtimeConfig}
              stripePromise={appConfig.stripePromise}
            />
          </BaseLayout>
        );
      }}
      selfManagedConfigElement={<RedirectToHome />}
    />
  );
};

const SupportPageWrapper = () => {
  return (
    <AppConfigSwitch
      // Impersonation sends every global API request as a GET, so opening a
      // ticket would fetch the list and look like it worked. Tickets belong
      // to the signed-in user anyway.
      cloudConfigElement={({ runtimeConfig }) =>
        runtimeConfig.isImpersonating ? (
          <RedirectToHome />
        ) : (
          <BaseLayout>
            <SupportPage />
          </BaseLayout>
        )
      }
      selfManagedConfigElement={<RedirectToHome />}
    />
  );
};

const ByocRoutesWrapper = () => {
  return (
    <AppConfigSwitch
      // Impersonation turns stack writes into GETs, as on the support page.
      cloudConfigElement={({ runtimeConfig }) =>
        runtimeConfig.isImpersonating ? (
          <RedirectToHome />
        ) : (
          <BaseLayout>
            <ByocRoutes />
          </BaseLayout>
        )
      }
      selfManagedConfigElement={<RedirectToHome />}
    />
  );
};

const EnvironmentNotReadyRoutesWrapper = () => {
  return (
    <AppConfigSwitch
      cloudConfigElement={({ runtimeConfig }) => {
        if (runtimeConfig.isImpersonating) {
          return <RedirectToHome />;
        }
        // Users without database access, such as Billing Admins, have no
        // usable region. Send them to usage instead. Requiring invoice read
        // avoids a loop, since the usage routes redirect home without it.
        const { user } = runtimeConfig;
        return (
          <RestrictIfBlocked>
            {!hasDatabaseAccessPermission(user) &&
            hasInvoiceReadPermission(user) ? (
              <Navigate to="/usage" replace />
            ) : (
              <EnvironmentNotReadyRoutes user={user} />
            )}
          </RestrictIfBlocked>
        );
      }}
      selfManagedConfigElement={<RedirectToHome />}
    />
  );
};

export const AuthenticatedRoutes = () => {
  const flags = useFlags();
  const isLicenseKeysEnabled = flags["license-keys-3833"];
  const isRbacEnabled = flags["rbac-ui-9904"];

  return (
    <>
      <AppInitializer />
      <SentryRoutes>
        <Route
          path="/regions/:regionSlug/*"
          element={
            <RestrictIfBlocked>
              <EnvironmentRoutes />
            </RestrictIfBlocked>
          }
        />
        <Route
          path="/access"
          element={<Navigate to="/access/app-passwords" replace />}
        />
        <Route
          path="/access/app-passwords/*"
          element={
            <AppConfigSwitch
              cloudConfigElement={({ runtimeConfig }) =>
                !runtimeConfig.isImpersonating ? (
                  <BaseLayout>
                    <AppPasswordRoutes user={runtimeConfig.user} />
                  </BaseLayout>
                ) : (
                  <RedirectToHome />
                )
              }
              selfManagedConfigElement={<RedirectToHome />}
            />
          }
        />

        {isLicenseKeysEnabled && (
          <Route path="license">
            <Route
              index
              path="*"
              element={
                <BaseLayout>
                  <LicenseRoutes />
                </BaseLayout>
              }
            />
          </Route>
        )}
        {isRbacEnabled && (
          <Route path="roles">
            <Route
              index
              path="*"
              element={
                <BaseLayout>
                  <RolesRoutes />
                </BaseLayout>
              }
            />
          </Route>
        )}
        <Route path={environmentNotReadyPath}>
          <Route
            index
            path="*"
            element={<EnvironmentNotReadyRoutesWrapper />}
          />
        </Route>
        <Route path="usage">
          <Route index path="*" element={<UsageRoutesWrapper />} />
        </Route>
        {flags["support-page-cns-147"] && (
          <Route path="support/*" element={<SupportPageWrapper />} />
        )}
        {flags["byoc-setup-cdx-22"] && (
          <Route path="byoc/*" element={<ByocRoutesWrapper />} />
        )}
        {flags["internal-apps"] && (
          <Route path="internal">
            <Route index path="*" element={<InternalRoutes />} />
          </Route>
        )}
        <Route path="*" element={<RedirectToHome />} />
      </SentryRoutes>
    </>
  );
};

type RegionParams = "regionSlug";

const RestrictIfBlocked = ({ children }: React.PropsWithChildren) => {
  const isCurrentOrganizationBlocked = useIsCurrentOrganizationBlocked();
  if (isCurrentOrganizationBlocked) {
    return (
      <BaseLayout>
        <BlockedState />
      </BaseLayout>
    );
  }
  return children;
};

const EnvironmentRoutes = () => {
  const flags = useFlags();
  const appConfig = useAppConfig();
  const params = useParams<RegionParams>();
  const maybeOrganizationId = useMaybeCurrentOrganizationId();

  const navigate = useNavigate();
  const environments = useEnvironmentsWithHealth();
  const [currentRegionId, setCurrentRegionId] = useAtom(currentRegionIdAtom);
  const [defaultRegion] = useAtom(defaultRegionSelector);
  assert(params.regionSlug);
  const regionId = useRegionSlugToId(params.regionSlug);

  React.useEffect(() => {
    if (regionId && !isEnvironmentReady(environments.get(regionId))) {
      assert(params.regionSlug);
      navigate(environmentNotReadyPath, { replace: true });
    }
  }, [environments, navigate, params.regionSlug, regionId]);

  React.useEffect(() => {
    if (!regionId) {
      navigate(`/regions/${regionIdToSlug(defaultRegion)}`);
      return;
    }

    if (currentRegionId !== regionId) {
      // Synchronize the url with jotai, this happens on navigation to a link to another cluster or back navigation
      setCurrentRegionId(regionId);
    }
  }, [
    defaultRegion,
    currentRegionId,
    navigate,
    params.regionSlug,
    regionId,
    setCurrentRegionId,
  ]);

  const isOrganizationIdLoading =
    maybeOrganizationId !== null && maybeOrganizationId.isLoading;

  if (!regionId || isOrganizationIdLoading) {
    return null;
  }

  const organizationId =
    maybeOrganizationId !== null ? maybeOrganizationId.data : undefined;

  // The drop-down console is an experiment, so it only ships to cloud staging.
  const isQuakeConsoleEnabled =
    appConfig.mode === "cloud" && appConfig.currentStack === "staging";

  return (
    <ShellWebsocketProvider regionId={regionId} organizationId={organizationId}>
      {/* A region switch runs in a transition, which keeps a suspended page's
          previous content on screen. Its actions would already target the new
          region, so remount the pages to show their loading state instead. */}
      <SentryRoutes key={regionId}>
        <Route
          path={HOME_PAGE_SLUG}
          element={
            <BaseLayout>
              <ShellLayout>
                <ShellRoutes />
              </ShellLayout>
            </BaseLayout>
          }
        />
        <Route path="objects">
          <Route
            index
            path="*"
            element={
              <BaseLayout sectionNav={<ObjectExplorerRoutes />}>
                <ObjectExplorerDetailRoutes />
              </BaseLayout>
            }
          />
        </Route>
        <Route path="clusters">
          <Route
            index
            path="*"
            element={
              <BaseLayout>
                <ClusterRoutes />
              </BaseLayout>
            }
          />
        </Route>
        <Route path="sources">
          <Route
            index
            path="*"
            element={
              <BaseLayout>
                <SourceRoutes />
              </BaseLayout>
            }
          />
        </Route>
        <Route
          path="sinks"
          element={
            <BaseLayout>
              <SinksList />
            </BaseLayout>
          }
        />
        {flags["environment-overview-2855"] && (
          <Route
            path="environment-overview"
            element={
              <BaseLayout>
                <EnvironmentOverviewRoutes />
              </BaseLayout>
            }
          />
        )}
        {flags["maintained-objects-ui-50"] && (
          <Route
            path="maintained-objects/*"
            element={
              <BaseLayout>
                <MaintainedObjectsRoutes />
              </BaseLayout>
            }
          />
        )}

        {/* TODO: default to off before this leaves draft, as in NavMenu. */}
        {flags["deployments-ui-prototype"] !== false && (
          <Route
            path="deployments/*"
            element={
              <BaseLayout>
                <DeploymentsRoutes />
              </BaseLayout>
            }
          />
        )}
        <Route path="freshness">
          <Route
            index
            path="*"
            element={
              <BaseLayout>
                <FreshnessRoutes />
              </BaseLayout>
            }
          />
        </Route>
        <Route path="query-history">
          <Route
            index
            path="*"
            element={
              <BaseLayout>
                <QueryHistoryRoutes />
              </BaseLayout>
            }
          />
        </Route>
        <Route
          path="*"
          element={<Navigate to={homePagePath(params.regionSlug)} replace />}
        />
      </SentryRoutes>
      {isQuakeConsoleEnabled && <QuakeConsole />}
    </ShellWebsocketProvider>
  );
};

const RedirectToHome = () => {
  const location = useLocation();
  useEnvironmentsWithHealth();
  const regionSlug = useRegionSlug();
  const navigate = useNavigate();
  const [currentEnvironment] = useAtom(currentEnvironmentState);

  // For Frontegg routes, we return null and let Frontegg handle it.
  const isFronteggRoute = getIsFronteggRoute(location.pathname);

  React.useEffect(() => {
    if (!isFronteggRoute) {
      /*
       * Note: It's important to use `useNavigate` rather than the `<Navigate>` component since sometimes this flow can happen:
       * 1. Frontegg redirects to the root path
       * 2. We redirect
       * 3. Frontegg redirects to root path again before we can unmount RedirectToHome
       * 4. Navigate gets rendered instead of re-mounted, which doesn't trigger a redirect
       */
      if (!currentEnvironment || !isEnvironmentReady(currentEnvironment)) {
        navigate(environmentNotReadyPath, { replace: true });
      } else {
        navigate(homePagePath(regionSlug), { replace: true });
      }
    }
  });

  return null;
};
