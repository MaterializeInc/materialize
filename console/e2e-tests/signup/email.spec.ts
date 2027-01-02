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
import retry from "p-retry";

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

// Requests to Frontegg sometimes fail or hang.
const RETRIES = { retries: 4 };
const REQUEST_TIMEOUT = 10_000;
const PLAN_TIMEOUT = 60_000;
const REGION_READY_TIMEOUT = 5 * 60_000;
const REGION_DELETED_TIMEOUT = 8 * 60_000;

let frontegg: HttpClient;
let account: { userId: string; tenantId: string } | undefined;
let regionRequested = false;

/** Signs in again on each call, because access tokens expire after 10 minutes. */
async function authorization(request: APIRequestContext) {
  const { accessToken } = await retry(async () => {
    const response = await request.post(
      buildFronteggUrl("/identity/resources/auth/v1/user"),
      { data: { email: EMAIL, password: PASSWORD }, timeout: REQUEST_TIMEOUT },
    );
    await expect(response, "the new user can sign in").toBeOK();
    return response.json();
  }, RETRIES);
  return { authorization: `Bearer ${accessToken}` };
}

async function deleteFromFrontegg(path: string) {
  await retry(async () => {
    try {
      await frontegg.delete(path);
    } catch (error) {
      // An earlier attempt can succeed even though its response got lost.
      const { response } = error as { response?: { status: number } };
      if (response?.status !== 404) throw error;
    }
  }, RETRIES);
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
    timeout: REQUEST_TIMEOUT,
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
    const headers = await authorization(request);
    await retry(async () => {
      const response = await request.delete(regionUrl(REGION), {
        headers,
        params: { hardDelete: "true" },
        timeout: REQUEST_TIMEOUT,
      });
      expect([202, 404], "the deletion starts").toContain(response.status());
    }, RETRIES);
    await expect(async () => {
      const region = await request.get(regionUrl(REGION), {
        headers,
        timeout: REQUEST_TIMEOUT,
      });
      expect(region.status(), "the region is deleted").toBe(204);
    }).toPass({ timeout: REGION_DELETED_TIMEOUT, intervals: [2_000] });
  }
  await deleteFromFrontegg(`identity/resources/users/v1/${userId}`);
  await deleteFromFrontegg(`tenants/resources/tenants/v1/${tenantId}`);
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
    const { data } = await retry(
      () =>
        frontegg.post(
          `identity/resources/users/v1/${userId}/links/generate-activation-token`,
          {},
        ),
      RETRIES,
    );
    const query = new URLSearchParams({ userId, token: data.token });
    await page.goto(`${CONSOLE_ADDR}/account/activate?${query}`);
    await page
      .locator("[name=password]")
      .fill(PASSWORD, { timeout: FRONTEGG_LOADING_TIMEOUT });
    await page.locator("[name=confirmPassword]").fill(PASSWORD);
    await page.locator("[data-test-id=activate-btn]").click();
    await page
      .getByTestId("enable-region")
      .waitFor({ timeout: FRONTEGG_LOADING_TIMEOUT });
  });

  await test.step("the first user is an admin", async () => {
    const headers = await authorization(request);
    const { roles } = await retry(async () => {
      const response = await request.get(
        buildFronteggUrl("/identity/resources/users/v2/me"),
        { headers, timeout: REQUEST_TIMEOUT },
      );
      await expect(response).toBeOK();
      return response.json();
    }, RETRIES);
    expect(roles.map(({ key }: { key: string }) => key)).toContain(ADMIN_ROLE);
  });

  await test.step("the organization has a plan", async () => {
    assert(appConfig.mode === "cloud");
    const url = `${appConfig.cloudGlobalApiUrl}/api/organization`;
    const headers = await authorization(request);
    await expect(async () => {
      const response = await request.get(url, {
        headers,
        timeout: REQUEST_TIMEOUT,
      });
      await expect(response).toBeOK();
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
    // The Console shows this once it can run a query in the new environment.
    await page
      .getByText(`${REGION.id} is ready!`)
      .waitFor({ timeout: REGION_READY_TIMEOUT });
  });
});
