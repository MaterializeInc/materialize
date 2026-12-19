// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

export interface UiPreview {
  ldFlag: string;
  label: string;
  /**
   * Offers the opt-in in self-managed too, where the flag comes from
   * `flexibleDeploymentFlags`. See `useUiPreview`.
   */
  selfManagedOptIn?: boolean;
  /** Starts users on the new UI. The toggle then offers the way back. */
  defaultOptIn?: boolean;
}

/**
 * UI previews users can opt into from the profile menu. Each entry pairs the
 * LaunchDarkly flag that offers the preview with the label shown on its
 * toggle. Opting in is per browser, see useUiPreview.
 *
 * To put a UI behind a preview toggle, add an entry here and render the new
 * UI when `useUiPreview(<key>).isEnabled`.
 */
export const UI_PREVIEWS = {
  clusterListUsageMetrics: {
    ldFlag: "usage-metrics-in-cluster-list-CNS121",
    label: "Cluster list usage metrics",
    defaultOptIn: true,
  },
  clusterDetailsRedesign: {
    ldFlag: "cluster-details-page-cns-173",
    label: "Cluster details redesign",
    selfManagedOptIn: true,
    defaultOptIn: true,
  },
} as const satisfies Record<string, UiPreview>;

export type UiPreviewKey = keyof typeof UI_PREVIEWS;
