// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { useToast } from "@chakra-ui/react";
import * as Sentry from "@sentry/react";
import { useQueryClient } from "@tanstack/react-query";
import { useAtom, useSetAtom } from "jotai";
import retry from "p-retry";
import React from "react";

import { useSegment } from "~/analytics/segment";
import { createRegion } from "~/api/cloudGlobalApi";
import { OpenApiFetchError } from "~/api/OpenApiFetchError";
import { cloudRegionsSelector } from "~/store/cloudRegions";
import {
  currentRegionIdAtom,
  environmentQueryKeys,
  markRegionCreating,
  maybeEnvironmentForRegion,
} from "~/store/environments";
import { assert } from "~/util";

export type CreateRegion = (regionId: string) => Promise<void>;

// Relies on the environment health polling in usePollEnvironmentHealth
const useCreateEnvironment = () => {
  const [creatingRegionId, setCreatingRegionId] = React.useState<string>();

  const { track } = useSegment();
  const toast = useToast({ position: "top" });
  const [cloudRegions] = useAtom(cloudRegionsSelector);
  const setCurrentRegion = useSetAtom(currentRegionIdAtom);
  const markCreating = useSetAtom(markRegionCreating);
  const queryClient = useQueryClient();

  const createRegionCallback = React.useCallback(
    async (regionId: string) => {
      const region = cloudRegions.get(regionId);
      assert(region);
      setCreatingRegionId(regionId);
      setCurrentRegion(regionId);
      try {
        await retry(
          async () => {
            await createRegion(region.provider, region.region);
          },
          // 5 tries total, no backoff
          { retries: 4, minTimeout: 0, factor: 1 },
        );
        track("Enable Region Succeeded", { regionId });
        // A poll already in flight may still report the region as disabled.
        await queryClient.cancelQueries({
          queryKey: environmentQueryKeys.allEnvironmentHealth(),
        });
        markCreating(regionId);
      } catch (error) {
        Sentry.captureException(error);
        console.error(error);
        track("Enable Region Failed", {
          regionId,
          status: error instanceof OpenApiFetchError ? error.status : undefined,
        });
        setCreatingRegionId(undefined);
        toast({
          title: "Failed to enable region.",
          status: "error",
        });
      }
    },
    [cloudRegions, markCreating, queryClient, setCurrentRegion, toast, track],
  );

  const [newEnvironment] = useAtom(
    maybeEnvironmentForRegion({
      regionId: creatingRegionId,
    }),
  );

  React.useEffect(() => {
    if (
      creatingRegionId &&
      newEnvironment &&
      newEnvironment.state !== "disabled"
    ) {
      setCreatingRegionId(undefined);
    }
  }, [creatingRegionId, newEnvironment]);

  return {
    creatingRegionId,
    createRegion: createRegionCallback,
  };
};

export default useCreateEnvironment;
