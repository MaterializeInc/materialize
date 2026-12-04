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

import { AppConfigSwitch } from "~/config/AppConfigSwitch";

import { QuickstartModal } from "./QuickstartModal";
import {
  quickstartOpenAtom,
  useQuickstartProgress,
  useQuickstartTracking,
} from "./store";
import { useIsQuickstartAvailable } from "./useIsQuickstartAvailable";
import { useQuickstartPromptSeen } from "./useQuickstartPromptSeen";

const QuickstartRoot = ({
  opensOnFirstVisit,
}: {
  opensOnFirstVisit: boolean;
}) => {
  const tracking = useQuickstartTracking();
  const isAvailable = useIsQuickstartAvailable();
  const [isOpen, setIsOpen] = useAtom(quickstartOpenAtom);
  const [promptSeen, setPromptSeen] = useQuickstartPromptSeen();
  const [progress] = useQuickstartProgress();

  // The first time a browser sees a healthy environment, the quickstart
  // offers itself. After that it only opens when asked.
  React.useEffect(() => {
    if (opensOnFirstVisit && isAvailable && !promptSeen) {
      setPromptSeen(true);
      setIsOpen(true);
      tracking.opened("first_visit");
    }
  }, [
    opensOnFirstVisit,
    isAvailable,
    promptSeen,
    setPromptSeen,
    setIsOpen,
    tracking,
  ]);

  if (!isAvailable) return null;

  return (
    <QuickstartModal
      isOpen={isOpen}
      onClose={() => {
        tracking.closed(progress.step);
        setIsOpen(false);
      }}
    />
  );
};

/**
 * Mounts the quickstart for the current environment. Rendered once by the
 * base layout. Open it from anywhere with `useOpenQuickstart`.
 *
 * It is left out while impersonating, because it writes to the environment.
 */
export const Quickstart = () => {
  return (
    <AppConfigSwitch
      cloudConfigElement={({ runtimeConfig }) =>
        runtimeConfig.isImpersonating ? null : (
          <QuickstartRoot opensOnFirstVisit />
        )
      }
      selfManagedConfigElement={<QuickstartRoot opensOnFirstVisit={false} />}
    />
  );
};
