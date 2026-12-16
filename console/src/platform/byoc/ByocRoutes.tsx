// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import React from "react";
import { Navigate, Route } from "react-router-dom";

import { BYOC_PATH } from "~/platform/routeHelpers";
import { SentryRoutes } from "~/sentry";

import { ByocStackDetail } from "./ByocStackDetail";
import { ByocStacksPage } from "./ByocStacksPage";
import { NewByocStack } from "./NewByocStack";

export const ByocRoutes = () => {
  return (
    <SentryRoutes>
      <Route path="/" element={<ByocStacksPage />} />
      <Route path="new" element={<NewByocStack />} />
      <Route path=":stackName" element={<ByocStackDetail />} />
      <Route path="*" element={<Navigate to={BYOC_PATH} replace />} />
    </SentryRoutes>
  );
};
