// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { screen } from "@testing-library/react";
import React from "react";
import { Route, Routes } from "react-router-dom";

import { buildByocStacksResponse } from "~/api/mocks/cloudGlobalApiHandlers";
import server from "~/api/mocks/server";
import { renderComponent, RenderWithPathname } from "~/test/utils";

import { ByocRoutes } from "./ByocRoutes";

describe("ByocRoutes", () => {
  it("sends an unknown BYOC path back to the stack list", async () => {
    server.use(buildByocStacksResponse());
    await renderComponent(
      <RenderWithPathname>
        <Routes>
          <Route path="byoc/*" element={<ByocRoutes />} />
        </Routes>
      </RenderWithPathname>,
      { initialRouterEntries: ["/byoc/byoc-1/no-such-page"] },
    );

    expect(await screen.findByText("No stacks yet")).toBeVisible();
    expect(screen.getByTestId("pathname")).toHaveTextContent(/^\/byoc$/);
  });
});
