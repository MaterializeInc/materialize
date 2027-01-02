// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import assert from "node:assert";

// eslint-disable-next-line no-restricted-imports
import { FronteggAuthenticator, HttpClient } from "@frontegg/client";
import { APIRequestContext, expect, test } from "@playwright/test";

import { buildFronteggUrl } from "~/api/frontegg/index";
import { appConfig } from "~/config/AppConfig";

import {
  CONSOLE_ADDR,
  FRONTEGG_CLIENT_ID,
  FRONTEGG_LOADING_TIMEOUT,
  FRONTEGG_SECRET_KEY,
  PASSWORD,
  REGIONS,
  regionUrl,
} from "../util";

// Staging only accepts sign-ups from our own domains.
const EMAIL = `infra+signup-test-${Date.now()}@materialize.io`;
const REGION = REGIONS[0];
/** The key of the Organization Admin role, from the cloud repo's `infra/frontegg.py`. */
const ADMIN_ROLE = "MaterializePlatformAdmin";

const PLAN_TIMEOUT = 60_000;
const REGION_READY_TIMEOUT = 5 * 60_000;
const REGION_DELETED_TIMEOUT = 8 * 60_000;

let frontegg: HttpClient;
let account: { userId: string; tenantId: string } | undefined;
let regionRequested = false;

/** Signs in again on each call, because access tokens expire after 10 minutes. */
async function authorization(request: APIRequestContext) {
  const response = await request.post(
    buildFronteggUrl("/identity/resources/auth/v1/user"),
    { data: { email: EMAIL, password: PASSWORD } },
  );
  expect(response, "the new user can sign in").toBeOK();
  const { accessToken } = await response.json();
  return { authorization: `Bearer ${accessToken}` };
}

test.beforeAll(async () => {
  assert(
    FRONTEGG_CLIENT_ID && FRONTEGG_SECRET_KEY,
    "Please set $E2E_FRONTEGG_CLIENT_ID and $E2E_FRONTEGG_SECRET_KEY. Without them, the test can neither activate the new user nor delete it.",
  );
  const authenticator = new FronteggAuthenticator();
  await authenticator.init(FRONTEGG_CLIENT_ID, FRONTEGG_SECRET_KEY);
  frontegg = new HttpClient(authenticator, {
    baseURL: "https://api.frontegg.com",
  });
});

test.beforeEach(async ({ page }) => {
  await page.route(/intercom|hubspot|hs-scripts|hsforms/, (route) =>
    route.abort(),
  );
});

test.afterEach(async ({ request }) => {
  if (!account) return;

  test.setTimeout(REGION_DELETED_TIMEOUT + 60_000);

  const { userId, tenantId } = account;
  if (regionRequested) {
    // NOTE: The region has to be gone before the organization is. Nobody can
    // delete an environment whose organization no longer exists.
    await expect(async () => {
      const headers = await authorization(request);
      await request.delete(regionUrl(REGION), {
        headers,
        params: { hardDelete: "true" },
        timeout: 90_000,
      });
      const region = await request.get(regionUrl(REGION), { headers });
      expect(region.status(), "the region is deleted").toBe(204);
    }).toPass({ timeout: REGION_DELETED_TIMEOUT });
  }
  await frontegg.delete(`identity/resources/users/v1/${userId}`);
  await frontegg.delete(`tenants/resources/tenants/v1/${tenantId}`);
});

test("an email sign-up can enable a region", async ({ page, request }) => {
  test.setTimeout(REGION_READY_TIMEOUT + 4 * 60_000);

  await test.step("sign up", async () => {
    await page.goto(`${CONSOLE_ADDR}/account/sign-up`);
    await page
      .locator("[name=email]")
      .fill(EMAIL, { timeout: FRONTEGG_LOADING_TIMEOUT });
    await page.locator("[name=name]").fill("Sign-up test");
    await page.locator("[name=companyName]").fill("Sign-up test");
    const [response] = await Promise.all([
      page.waitForResponse(
        (r) =>
          r.url().endsWith("/users/v1/signUp") &&
          r.request().method() === "POST",
        { timeout: FRONTEGG_LOADING_TIMEOUT },
      ),
      page.locator("[data-test-id=signupSubmit-btn]").click(),
    ]);
    expect(response.ok(), "the sign-up is accepted").toBe(true);
    const { userId, tenantId } = await response.json();
    assert(userId && tenantId, "Expected the new user's ID and organization");
    account = { userId, tenantId };
  });

  assert(account);
  const { userId } = account;

  await test.step("activate the user", async () => {
    // The same link that the activation email has.
    const { data } = await frontegg.post(
      `identity/resources/users/v1/${userId}/links/generate-activation-token`,
      {},
    );
    const query = new URLSearchParams({ userId, token: data.token });
    await page.goto(`${CONSOLE_ADDR}/account/activate?${query}`);
    const passwords = page.locator("input[type=password]");
    await passwords.first().waitFor({ timeout: FRONTEGG_LOADING_TIMEOUT });
    for (const password of await passwords.all()) {
      await password.fill(PASSWORD);
    }
    await page.locator("button[type=submit]").click();
    await page
      .getByTestId("enable-region")
      .waitFor({ timeout: FRONTEGG_LOADING_TIMEOUT });
  });

  await test.step("the first user is an admin", async () => {
    const response = await request.get(
      buildFronteggUrl("/identity/resources/users/v2/me"),
      { headers: await authorization(request) },
    );
    expect(response).toBeOK();
    const { roles } = await response.json();
    expect(roles.map(({ key }: { key: string }) => key)).toContain(ADMIN_ROLE);
  });

  await test.step("the organization has a plan", async () => {
    assert(appConfig.mode === "cloud");
    const url = `${appConfig.cloudGlobalApiUrl}/api/organization`;
    const headers = await authorization(request);
    await expect(async () => {
      const response = await request.get(url, { headers });
      expect(response).toBeOK();
      expect(await response.json()).toMatchObject({
        blocked: false,
        subscription: expect.anything(),
      });
    }).toPass({ timeout: PLAN_TIMEOUT });
  });

  await test.step("enable a region", async () => {
    await page.getByTestId("region-options").getByLabel(REGION.id).click();
    regionRequested = true;
    await page
      .getByRole("button", { name: "Get started with Materialize" })
      .click();
    await page
      .getByText("We’re creating your environment")
      .waitFor({ timeout: 60_000 });
    const headers = await authorization(request);
    await expect(async () => {
      const response = await request.get(regionUrl(REGION), { headers });
      expect(await response.json()).toMatchObject({
        regionState: "enabled",
        regionInfo: { resolvable: true },
      });
    }).toPass({ timeout: REGION_READY_TIMEOUT });
  });
});
