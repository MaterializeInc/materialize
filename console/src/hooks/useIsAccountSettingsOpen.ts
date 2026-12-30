// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import React from "react";

/**
 * Whether Frontegg's Account settings are open. Frontegg reports neither
 * opening nor closing, but its dialog is only in here while they are.
 */
export const useIsAccountSettingsOpen = () => {
  const [isOpen, setIsOpen] = React.useState(false);
  React.useEffect(() => {
    const settings = document
      .querySelector('[id^="frontegg-admin-portal-container"]')
      ?.shadowRoot?.querySelector(".frontegg-root-content");
    if (!settings) return;
    const update = () =>
      setIsOpen(settings.querySelector('[role="dialog"]') !== null);
    update();
    const observer = new MutationObserver(update);
    observer.observe(settings, { childList: true, subtree: true });
    return () => observer.disconnect();
  }, []);
  return isOpen;
};
