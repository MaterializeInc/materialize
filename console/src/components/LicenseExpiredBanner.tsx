// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import * as React from "react";

import { useLicenseKey } from "~/access/license/queries";
import { AppConfigSwitch } from "~/config/AppConfigSwitch";
import license from "~/ddir/license.ddp?raw";
import { Mount } from "~/ddir/Mount";
import { bytes, pair } from "~/ddir/relations";
import { SUPPORT_URL } from "~/externalUrls";
import { useIsSuperUser } from "~/hooks/useIsSuperUser";
import useLocalStorage from "~/hooks/useLocalStorage";

/** Stores the epoch milliseconds of the most recent dismissal, 0 if never. */
export const LICENSE_EXPIRED_DISMISSED_AT_KEY =
  "mz-license-expired-dismissed-at";

/** How long a dismissal lasts before the banner shows again. */
export const DISMISSAL_DURATION_MS = 7 * 24 * 60 * 60 * 1000;

const LicenseExpiredBannerContent = () => {
  const { isSuperUser } = useIsSuperUser();
  const { data } = useLicenseKey();

  const [dismissedAt, setDismissedAt] = useLocalStorage<number>(
    LICENSE_EXPIRED_DISMISSED_AT_KEY,
    0,
  );
  const [now, setNow] = React.useState(Date.now);
  React.useEffect(() => {
    const timer = setInterval(() => setNow(Date.now()), 60_000);
    return () => clearInterval(timer);
  }, []);
  const key = data?.rows.at(0);
  const expiration = key?.expiration
    ? new Date(key.expiration).getTime()
    : undefined;
  return (
    <Mount
      className="ddir-license"
      program={license}
      inputs={{
        license:
          expiration && Number.isFinite(expiration)
            ? [
                pair(
                  1,
                  `tuple(${expiration},${Number(!!key?.organization?.includes("@"))})`,
                ),
              ]
            : [],
        clock: [pair(1, now)],
        preference: [pair(1, `tuple(${dismissedAt},${DISMISSAL_DURATION_MS})`)],
        admin: [pair(1, Number(!!isSuperUser))],
        support: [pair(1, bytes(SUPPORT_URL))],
      }}
      action={(name) => {
        if (name === "dismiss") setDismissedAt(Date.now());
      }}
    />
  );
};
/**
 * A full-width banner shown to self-managed super users when the environment's
 * license has expired. Community licenses point at the license page for
 * self-service renewal, enterprise licenses at support. Dismissible, with the
 * dismissal persisted in local storage for a week, after which the banner
 * shows again.
 */
export const LicenseExpiredBanner = () => (
  <AppConfigSwitch selfManagedConfigElement={<LicenseExpiredBannerContent />} />
);
