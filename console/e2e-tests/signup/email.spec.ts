// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import assert from "node:assert";
import { createHmac } from "node:crypto";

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
  REGIONS,
  regionUrl,
  STACK,
} from "../util";

const STAGING_CONSOLE = "https://staging.console.materialize.com";
// Staging only accepts sign-ups from our own domains.
const EMAIL = `infra+signup-test-${Date.now()}@materialize.io`;
const EMAIL_PATTERN = /^infra\+signup-test-(\d+)@materialize\.io$/;
const REGION = REGIONS[0];
const ORB_API_KEY = process.env.E2E_ORB_API_KEY;
/** The key of the Organization Admin role, from the cloud repo's `infra/frontegg.py`. */
const ADMIN_ROLE = "MaterializePlatformAdmin";

// Requests to Frontegg sometimes fail or hang. The waits add up to a minute,
// because Frontegg allows only a few sign-ins and deletions per minute for all
// of staging.
const RETRIES = { retries: 6 };
const REQUEST_TIMEOUT = 10_000;
const PLAN_TIMEOUT = 60_000;
const REGION_READY_TIMEOUT = 5 * 60_000;
const REGION_DELETED_TIMEOUT = 8 * 60_000;
/** Much longer than a run takes, so that no run deletes the account of another. */
const STALE_AFTER = 60 * 60_000;

let frontegg: HttpClient;
let accountCreated = false;

const startedAt = (email: string) => Number(EMAIL_PATTERN.exec(email)![1]);
const organizationFor = (email: string) => `Sign-up test ${startedAt(email)}`;

interface Account {
  id: string;
  email: string;
  tenantId: string;
  verified: boolean;
}

/**
 * Derived from the email, so that a later run can sign in as a user that a
 * killed run left behind.
 */
function passwordFor(email: string) {
  assert(FRONTEGG_SECRET_KEY);
  const digest = createHmac("sha256", FRONTEGG_SECRET_KEY)
    .update(email)
    .digest("hex");
  // Split into pairs, because Frontegg rejects 3 equal characters in a row.
  return `Aa1-${digest.slice(0, 32).match(/../g)!.join("-")}`;
}

/** Signs in again on each call, because access tokens expire after 10 minutes. */
async function authorization(request: APIRequestContext, email = EMAIL) {
  const { accessToken } = await retry(async () => {
    const response = await request.post(
      buildFronteggUrl("/identity/resources/auth/v1/user"),
      {
        data: { email, password: passwordFor(email) },
        timeout: REQUEST_TIMEOUT,
      },
    );
    expect(response.status(), "the new user can sign in").toBe(200);
    return response.json();
  }, RETRIES);
  return { authorization: `Bearer ${accessToken}` };
}

async function findTestAccounts(): Promise<Account[]> {
  const query = new URLSearchParams({
    _email: "infra+signup-test-",
    _limit: "200",
  });
  const { data } = await frontegg.get(`identity/resources/users/v3?${query}`);
  return data.items.filter(({ email }: Account) => EMAIL_PATTERN.test(email));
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

async function deleteOrbCustomer(tenantId: string) {
  // NOTE: Not Playwright's `request`, which would record the key in the trace.
  const orb = (method: string, path: string) =>
    fetch(`https://api.withorb.com/v1/customers/${path}`, {
      method,
      headers: { authorization: `Bearer ${ORB_API_KEY}` },
      signal: AbortSignal.timeout(REQUEST_TIMEOUT),
    });
  await retry(async () => {
    const found = await orb("GET", `external_customer_id/${tenantId}`);
    if (found.status === 404) return;
    assert(found.ok, `Orb returned ${found.status} for the customer`);
    const { id } = await found.json();
    const deleted = await orb("DELETE", id);
    assert(deleted.ok, `Orb returned ${deleted.status} for the deletion`);
  }, RETRIES);
}

async function deleteAccount(request: APIRequestContext, account: Account) {
  // Empty if an earlier cleanup got as far as deleting the organization.
  const { data: organizations } = await retry(
    () => frontegg.get(`tenants/resources/tenants/v1/${account.tenantId}`),
    RETRIES,
  );
  for (const { name } of organizations) {
    // Somebody could have invited a matching email to another organization.
    assert.equal(
      name,
      organizationFor(account.email),
      `${account.email} is not ours to delete`,
    );
  }
  // A user who never activated the account can't have enabled a region.
  if (organizations.length > 0 && account.verified) {
    // NOTE: The region has to be gone before the organization is. Nobody can
    // delete an environment whose organization no longer exists.
    const headers = await authorization(request, account.email);
    await retry(async () => {
      const response = await request.delete(regionUrl(REGION), {
        headers,
        params: { hardDelete: "true" },
        timeout: REQUEST_TIMEOUT,
      });
      // 404 means that there is no region.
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
  await deleteOrbCustomer(account.tenantId);
  // The user goes last, because later runs find what is left by its email.
  await deleteFromFrontegg(`tenants/resources/tenants/v1/${account.tenantId}`);
  await deleteFromFrontegg(`identity/resources/users/v1/${account.id}`);
}

test.beforeAll(async () => {
  assert(
    STACK === "staging" && CONSOLE_ADDR === STAGING_CONSOLE,
    `Please set $CONSOLE_ADDR to ${STAGING_CONSOLE}`,
  );
  assert(
    FRONTEGG_CLIENT_ID && FRONTEGG_SECRET_KEY && ORB_API_KEY,
    "Please set $E2E_FRONTEGG_CLIENT_ID, $E2E_FRONTEGG_SECRET_KEY and $E2E_ORB_API_KEY. Without them, the test can neither activate the new user nor clean up.",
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
  test.setTimeout(REGION_DELETED_TIMEOUT + 2 * 60_000);

  const accounts = await retry(async () => {
    const found = await findTestAccounts();
    if (accountCreated) {
      expect(found.map(({ email }) => email)).toContain(EMAIL);
    }
    return found;
  }, RETRIES);
  const own = accounts.filter(({ email }) => email === EMAIL);
  // Runs that were killed couldn't delete their accounts.
  const stale = accounts.filter(
    ({ email }) => Date.now() - startedAt(email) > STALE_AFTER,
  );
  const failures: unknown[] = [];
  for (const account of [...own, ...stale]) {
    await deleteAccount(request, account).catch((e) => failures.push(e));
  }
  expect(failures, "every account is deleted").toEqual([]);
});

test("an email sign-up can enable a region", async ({ page, request }) => {
  test.setTimeout(REGION_READY_TIMEOUT + 4 * 60_000);

  const userId = await test.step("sign up", async () => {
    await page.goto(`${CONSOLE_ADDR}/account/sign-up`);
    await page
      .locator("[name=email]")
      .fill(EMAIL, { timeout: FRONTEGG_LOADING_TIMEOUT });
    await page.locator("[name=name]").fill("Sign-up test");
    await page.locator("[name=companyName]").fill(organizationFor(EMAIL));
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
    accountCreated = true;
    return (await response.json()).userId as string;
  });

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
      .fill(passwordFor(EMAIL), { timeout: FRONTEGG_LOADING_TIMEOUT });
    await page.locator("[name=confirmPassword]").fill(passwordFor(EMAIL));
    await page.locator("[data-test-id=activate-btn]").click();
    await page
      .getByTestId("enable-region")
      .waitFor({ timeout: FRONTEGG_LOADING_TIMEOUT });
  });

  const headers = await authorization(request);

  await test.step("the first user is an admin", async () => {
    const { roles } = await retry(async () => {
      const response = await request.get(
        buildFronteggUrl("/identity/resources/users/v2/me"),
        { headers, timeout: REQUEST_TIMEOUT },
      );
      expect(response.status()).toBe(200);
      return response.json();
    }, RETRIES);
    expect(roles.map(({ key }: { key: string }) => key)).toContain(ADMIN_ROLE);
  });

  await test.step("the organization has a plan", async () => {
    assert(appConfig.mode === "cloud");
    const url = `${appConfig.cloudGlobalApiUrl}/api/organization`;
    await expect(async () => {
      const response = await request.get(url, {
        headers,
        timeout: REQUEST_TIMEOUT,
      });
      expect(response.status()).toBe(200);
      expect(await response.json()).toMatchObject({
        blocked: false,
        subscription: { type: expect.any(String) },
      });
    }).toPass({ timeout: PLAN_TIMEOUT });
  });

  await test.step("enable a region", async () => {
    await page.getByTestId("region-options").getByLabel(REGION.id).click();
    await page
      .getByRole("button", { name: "Get started with Materialize" })
      .click();
    // The Console shows this once it can run a query in the new environment.
    await page
      .getByText(`${REGION.id} is ready!`)
      .waitFor({ timeout: REGION_READY_TIMEOUT });
  });
});
