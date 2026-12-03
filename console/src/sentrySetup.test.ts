// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import * as Sentry from "@sentry/react";

type EnvelopeItem = { type: string; payload: Record<string, any> };

const sent = vi.hoisted((): EnvelopeItem[] => []);

// Runs the setup in `~/sentry` unchanged, except that envelopes land in `sent`
// instead of going out over the network.
vi.mock("@sentry/react", async (importOriginal) => {
  const actual = await importOriginal<typeof Sentry>();
  return {
    ...actual,
    init: (options: Sentry.BrowserOptions) =>
      actual.init({
        ...options,
        // Unit tests may build with Sentry disabled, which would send nothing.
        enabled: true,
        transport: () => ({
          send: async ([, items]) => {
            for (const [header, payload] of items) {
              sent.push({ type: header.type, payload: Object(payload) });
            }
            return {};
          },
          flush: async () => true,
        }),
      }),
  };
});

describe("Sentry setup", () => {
  beforeAll(async () => {
    // The shared test setup replaces the client that `~/sentry` sets up on
    // import, so the module has to run again.
    vi.resetModules();
    await import("~/sentry");
  });

  afterAll(() => {
    Sentry.init({});
  });

  beforeEach(() => {
    sent.length = 0;
    // A trace is sampled when its random number is below the sample rate.
    vi.spyOn(Math, "random").mockReturnValue(0);
  });

  async function finishTransaction(name: string) {
    Sentry.startNewTrace(() => Sentry.startSpan({ name }, () => undefined));
    await Sentry.flush();
  }

  function sentTransactions() {
    return sent.filter((item) => item.type === "transaction");
  }

  it("sends transactions, except those of an e2e test user", async () => {
    Sentry.setUser({
      email: "infra+cloud-integration-tests-staging-console-0@materialize.io",
    });
    await finishTransaction("e2e user transaction");
    Sentry.setUser({ email: "user@example.com" });
    await finishTransaction("user transaction");

    const names = sentTransactions().map((item) => item.payload.transaction);
    expect(names).toContain("user transaction");
    expect(names).not.toContain("e2e user transaction");
  });

  it("sends spans as part of their transaction", async () => {
    Sentry.startNewTrace(() =>
      Sentry.startSpan({ name: "parent" }, () =>
        Sentry.startSpan({ name: "child" }, () => undefined),
      ),
    );
    await Sentry.flush();

    expect(sent.map((item) => item.type)).not.toContain("span");
    const parent = sentTransactions().find(
      (item) => item.payload.transaction === "parent",
    );
    expect(parent?.payload.spans).toContainEqual(
      expect.objectContaining({ description: "child" }),
    );
  });

  it("does not ask the server to infer the user's IP address", async () => {
    await finishTransaction("any transaction");

    const [transaction] = sentTransactions();
    expect(transaction.payload.sdk.settings.infer_ip).toBe("never");
  });
});
