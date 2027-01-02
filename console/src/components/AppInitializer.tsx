// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { QueryObserver, useQueryClient } from "@tanstack/react-query";
import { useAtomValue } from "jotai";
import React from "react";

import { useSegmentPageTracking } from "~/analytics/segment";
import useHubspotNpsSurvey from "~/analytics/useHubspotNpsSurvey";
import { hasDatabaseAccessPermission } from "~/api/auth";
import { fetchOwners } from "~/api/materialize/owners";
import { AppConfigSwitch } from "~/config/AppConfigSwitch";
import { startReads } from "~/ddir/live";
import { User } from "~/external-library-wrappers/frontegg";
import useIntercom from "~/hooks/useIntercom";
import { usePrivileges } from "~/hooks/usePrivileges";
import { useSetInitialRegion } from "~/hooks/useSetInitialRegion";
import { useShowEnvironmentErrors } from "~/hooks/useShowEnvironmentErrors";
import { roleQueryKeys } from "~/platform/roles/queries";
import { useSentryIdentifyOrganization } from "~/sentry";
import { useSubscribeToAllClusters } from "~/store/allClusters";
import { useSubscribeToAllObjects } from "~/store/allObjects";
import { useSubscribeToAllSchemas } from "~/store/allSchemas";
import {
  usePollEnvironmentHealth,
  useWatchSpinningUpEnvironments,
} from "~/store/environments";
import { useTrackFocus } from "~/store/focus";
import { syncEngineCacheScopeLoadableAtom } from "~/store/syncEngineCache";

import IncidentStatusWidget from "./IncidentStatusWidget/IncidentStatusWidget";

/** Initializes global features, rendered after frontegg token is available if Cloud */
const useAppInitializer = ({
  canAccessDatabase,
  identity,
}: {
  identity?: string;
  canAccessDatabase: boolean;
}) => {
  const client = useQueryClient();
  const scope = useAtomValue(syncEngineCacheScopeLoadableAtom);
  const key = scope.state === "hasData" ? scope.data : undefined;
  React.useLayoutEffect(() => {
    if (canAccessDatabase && key)
      return startReads(client, (notify) => {
        const owners = new QueryObserver(client, {
          queryKey: roleQueryKeys.owners(),
          queryFn: ({ queryKey, signal }) =>
            fetchOwners({ queryKey, requestOptions: { signal } }),
          staleTime: 300_000,
          refetchInterval: 300_000,
        });
        const emit = () => {
          const result = owners.getCurrentResult();
          notify(
            result.isSuccess
              ? result.data.rows.filter((r) => r.isOwner).map((r) => r.id)
              : [],
          );
        };
        const stop = owners.subscribe(emit);
        emit();
        return stop;
      });
  }, [client, canAccessDatabase, key, identity]);
  useTrackFocus();
  usePollEnvironmentHealth({ intervalMs: 30_000, canAccessDatabase });
  useWatchSpinningUpEnvironments({ canAccessDatabase });
  useShowEnvironmentErrors();
  useSetInitialRegion();
  usePrivileges();
  useSubscribeToAllObjects();
  useSubscribeToAllSchemas();
  useSubscribeToAllClusters();

  return null;
};

export const CloudAppInitializer = ({ user }: { user: User }) => {
  useAppInitializer({
    canAccessDatabase: hasDatabaseAccessPermission(user),
    identity: JSON.stringify([
      user.id,
      user.roles.map((role) => role.key).sort(),
      user.permissions.map((permission) => permission.key).sort(),
    ]),
  });
  useHubspotNpsSurvey({ user });
  useSegmentPageTracking({ user });
  useSentryIdentifyOrganization({ user });
  useIntercom();
  return <IncidentStatusWidget />;
};

export const CloudImpersonationAppInitializer = () => {
  useAppInitializer({ canAccessDatabase: true });
  return null;
};

export const FlexibleDeploymentAppInitializer = () => {
  useAppInitializer({ canAccessDatabase: true });
  return null;
};

export const AppInitializer = () => {
  return (
    <AppConfigSwitch
      cloudConfigElement={({ runtimeConfig }) =>
        runtimeConfig.isImpersonating ? (
          <CloudImpersonationAppInitializer />
        ) : (
          <CloudAppInitializer user={runtimeConfig.user} />
        )
      }
      selfManagedConfigElement={<FlexibleDeploymentAppInitializer />}
    />
  );
};
