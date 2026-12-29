// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { useAtom } from "jotai";
import { atomWithStorage, createJSONStorage } from "jotai/utils";
import { atomFamily } from "jotai-family";

import { UI_PREVIEWS, UiPreview, UiPreviewKey } from "~/config/uiPreviews";
import { useAppConfig } from "~/config/useAppConfig";
import { useFlags } from "~/hooks/useFlags";

export const uiPreviewOptInStorageKey = (key: UiPreviewKey) =>
  `uiPreviewOptIn:${key}`;

export const uiPreviewCollapsedStorageKey = (key: UiPreviewKey) =>
  `uiPreviewCollapsed:${key}`;

// Per-browser opt-ins. The LaunchDarkly flag only controls whether a preview
// is offered, so it can be pulled for everyone at once.
const optInAtomFamily = atomFamily((key: UiPreviewKey) => {
  const preview: UiPreview = UI_PREVIEWS[key];
  // The default only applies until the user toggles, a stored choice wins.
  return atomWithStorage(
    uiPreviewOptInStorageKey(key),
    preview.defaultOptIn === true,
    undefined,
    { getOnInit: true },
  );
});

// Collapse lasts for the tab session only, the full pill returns next visit.
const collapsedAtomFamily = atomFamily((key: UiPreviewKey) =>
  atomWithStorage(
    uiPreviewCollapsedStorageKey(key),
    false,
    createJSONStorage(() => sessionStorage),
    { getOnInit: true },
  ),
);

// Previews are a cloud experiment mechanism. Self-managed builds have no
// LaunchDarkly, so they ship the gated UI outright and offer no choice, unless
// the preview asks for the opt-in there too.
const offersOptIn = (isCloud: boolean, key: UiPreviewKey) => {
  const preview: UiPreview = UI_PREVIEWS[key];
  return isCloud || preview.selfManagedOptIn === true;
};

/** Gates a UI preview: offered via its LaunchDarkly flag, enabled per user. */
export const useUiPreview = (key: UiPreviewKey) => {
  const appConfig = useAppConfig();
  const flags = useFlags();
  const [optIn, setOptIn] = useAtom(optInAtomFamily(key));
  const [isCollapsed, setCollapsed] = useAtom(collapsedAtomFamily(key));
  const isOptIn = offersOptIn(appConfig.mode === "cloud", key);
  const flagOn = Boolean(flags[UI_PREVIEWS[key].ldFlag]);
  return {
    /** Whether to offer the preview toggle to this user at all. */
    isAvailable: isOptIn && flagOn,
    /** Whether to render the new UI. */
    isEnabled: isOptIn ? flagOn && optIn : flagOn,
    setOptIn,
    /** Whether the on-page pill is collapsed to its icon. The profile menu ignores this. */
    isCollapsed,
    setCollapsed,
  };
};

/** Keys of the previews offered to this user, for listing their toggles. */
export const useOfferedUiPreviewKeys = (): UiPreviewKey[] => {
  const appConfig = useAppConfig();
  const flags = useFlags();
  const isCloud = appConfig.mode === "cloud";
  return (Object.keys(UI_PREVIEWS) as UiPreviewKey[]).filter(
    (key) =>
      offersOptIn(isCloud, key) && Boolean(flags[UI_PREVIEWS[key].ldFlag]),
  );
};
