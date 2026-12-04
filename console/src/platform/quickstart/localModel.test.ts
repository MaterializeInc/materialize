// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { afterEach, describe, expect, it, vi } from "vitest";

import { getStore } from "~/jotai";

import {
  askLocalModel,
  buildPrompt,
  LanguageModelFactory,
  localModelAtom,
  MAX_INSTRUCTIONS_LENGTH,
  MAX_QUESTION_LENGTH,
  ModelAvailability,
  prepareLocalModel,
  PromptContext,
  resetLocalModel,
} from "./localModel";
import { ConnectionRiskRow, OptionRow } from "./sql";

const ROW: ConnectionRiskRow = {
  traveler: "Marcus Lee",
  tier: "Basic",
  inbound: "AX 230",
  outbound: "AX 512",
  layoverMin: -10,
  status: "will miss",
};

const OPTIONS: OptionRow[] = [
  {
    traveler: "Marcus Lee",
    flight: "AX 514",
    departs: "16:40",
    layoverMin: 80,
    seatsLeft: 3,
  },
];

/** A stand-in for the browser's `LanguageModel`. */
function installModel(availability: ModelAvailability) {
  const prompt = vi.fn(async (_input: string) => "  Marcus Lee will miss.  ");
  const destroy = vi.fn();
  const base = {
    prompt,
    destroy: vi.fn(),
    clone: vi.fn(async () => ({ prompt, destroy, clone: vi.fn() })),
  };
  const factory = {
    availability: vi.fn(async () => availability),
    create: vi.fn(
      async (options: Parameters<LanguageModelFactory["create"]>[0]) => {
        options.monitor?.({
          addEventListener: (_type, listener) => listener({ loaded: 0.5 }),
        });
        return base;
      },
    ),
  } satisfies LanguageModelFactory;
  vi.stubGlobal("LanguageModel", factory);
  return { factory, prompt, destroy };
}

const setUserActivation = (isActive: boolean) =>
  vi.stubGlobal("navigator", { userActivation: { isActive } });

const status = () => getStore().get(localModelAtom).status;

afterEach(() => {
  vi.unstubAllGlobals();
  resetLocalModel();
});

const COUNTS = { "will miss": 1, "at risk": 0, "on track": 500_004 };
const context = (overrides: Partial<PromptContext> = {}): PromptContext => ({
  instructions: "Be brief.",
  counts: COUNTS,
  rows: [ROW],
  options: OPTIONS,
  ...overrides,
});

describe("buildPrompt", () => {
  it("gives the model the rows under the views' column names", () => {
    const prompt = buildPrompt("What now?", context());
    expect(prompt).toContain("Instructions: Be brief.");
    expect(prompt).toContain('"on track":500004');
    expect(prompt).toContain('"layover_min":-10');
    expect(prompt).toContain('"flight":"AX 514"');
    expect(prompt).toContain('"seats_left":3');
    expect(prompt.endsWith("Question: What now?")).toBe(true);
  });

  it("says when nobody needs help and there is nothing to rebook onto", () => {
    const prompt = buildPrompt("What now?", context({ rows: [], options: [] }));
    expect(prompt).toContain(
      "named in the question (from connection_risk): none",
    );
    expect(prompt).toContain(
      "Later flights with seats (from rebooking_options): none",
    );
  });

  it("carries the traveler being discussed into a follow-up", () => {
    expect(buildPrompt("And then?", context())).not.toContain(
      "being discussed",
    );
    expect(
      buildPrompt("And then?", context({ subject: "Marcus Lee" })),
    ).toContain("The traveler being discussed: Marcus Lee");
  });

  it("cuts an overlong question and overlong instructions", () => {
    const prompt = buildPrompt(
      "x".repeat(MAX_QUESTION_LENGTH + 50),
      context({ instructions: "y".repeat(MAX_INSTRUCTIONS_LENGTH + 50) }),
    );
    expect(prompt.split("Question: ")[1]).toHaveLength(MAX_QUESTION_LENGTH);
    expect(prompt.split("\n")[0]).toHaveLength(
      "Instructions: ".length + MAX_INSTRUCTIONS_LENGTH,
    );
  });
});

describe("prepareLocalModel", () => {
  it("reports a browser without the Prompt API as unsupported", async () => {
    await prepareLocalModel();
    expect(status()).toBe("unsupported");
  });

  it("reports a device that cannot run the model as unsupported", async () => {
    const { factory } = installModel("unavailable");
    await prepareLocalModel();
    expect(status()).toBe("unsupported");
    expect(factory.create).not.toHaveBeenCalled();
  });

  it("uses a model that is already on the machine straight away", async () => {
    const { factory } = installModel("available");
    setUserActivation(false);
    await prepareLocalModel();
    expect(status()).toBe("ready");
    expect(factory.create).toHaveBeenCalledTimes(1);
  });

  it("waits for a click before starting a download", async () => {
    const { factory } = installModel("downloadable");
    setUserActivation(false);
    await prepareLocalModel();
    expect(status()).toBe("downloadable");
    expect(factory.create).not.toHaveBeenCalled();

    setUserActivation(true);
    await prepareLocalModel();
    expect(status()).toBe("ready");
    expect(factory.create).toHaveBeenCalledTimes(1);
  });

  it("creates only one session however often it is called", async () => {
    const { factory } = installModel("available");
    await Promise.all([prepareLocalModel(), prepareLocalModel()]);
    await prepareLocalModel();
    expect(factory.create).toHaveBeenCalledTimes(1);
  });

  it("marks the model failed if it cannot be created", async () => {
    const { factory } = installModel("available");
    factory.create.mockRejectedValueOnce(new Error("no"));
    await prepareLocalModel();
    expect(status()).toBe("failed");
    expect(getStore().get(localModelAtom).error).toBe("Error: no");
  });
});

describe("askLocalModel", () => {
  it("refuses before the model is ready", async () => {
    await expect(askLocalModel("Who misses?")).rejects.toThrow();
  });

  it("answers from a throwaway copy of the session", async () => {
    const { prompt, destroy } = installModel("available");
    await prepareLocalModel();
    expect(await askLocalModel("About Marcus Lee")).toBe(
      "Marcus Lee will miss.",
    );
    expect(prompt.mock.calls[0][0]).toContain("Marcus Lee");
    expect(destroy).toHaveBeenCalledTimes(1);
  });
});
