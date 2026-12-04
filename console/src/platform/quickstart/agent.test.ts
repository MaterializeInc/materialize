// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { describe, expect, it } from "vitest";

import {
  connectionAnswer,
  findNamed,
  inTrouble,
  mostUrgent,
  nameCandidates,
  optionsFor,
  overviewAnswer,
  scriptedAnswer,
  willMiss,
} from "./agent";
import { ConnectionRiskRow, OptionRow } from "./sql";

const row = (
  traveler: string,
  tier: ConnectionRiskRow["tier"],
  inbound: string,
  outbound: string,
  layoverMin: number,
): ConnectionRiskRow => ({
  traveler,
  tier,
  inbound,
  outbound,
  layoverMin,
  status:
    layoverMin < 0 ? "will miss" : layoverMin < 45 ? "at risk" : "on track",
});

const PRIYA = row("Priya Shah", "Gold", "AX 101", "AX 718", 105);
const TOM = row("Tom Becker", "Basic", "AX 101", "AX 512", 55);
const MARCUS = row("Marcus Lee", "Basic", "AX 230", "AX 512", -10);
const AISHA = row("Aisha Khan", "Gold", "AX 230", "AX 718", 40);
const ELENA = row("Elena Ruiz", "Platinum", "AX 377", "AX 640", 35);

const CALM = [PRIYA, TOM];
/** AX 230 is an hour late: one traveler misses, two are at risk. */
const DELAYED = [...CALM, MARCUS, AISHA, ELENA];

const option = (
  traveler: string,
  flight: string,
  departs: string,
  seatsLeft: number,
): OptionRow => ({ traveler, flight, departs, layoverMin: 80, seatsLeft });

const OPTIONS = [
  option("Marcus Lee", "AX 516", "18:15", 12),
  option("Marcus Lee", "AX 514", "16:40", 1),
  option("Elena Ruiz", "AX 642", "17:05", 2),
];

describe("willMiss", () => {
  it("returns only the travelers whose layover is gone", () => {
    expect(willMiss(DELAYED).map((r) => r.traveler)).toEqual(["Marcus Lee"]);
    expect(willMiss(CALM)).toEqual([]);
  });
});

describe("inTrouble", () => {
  it("puts missed connections first, then the higher tier", () => {
    expect(inTrouble(DELAYED).map((r) => r.traveler)).toEqual([
      "Marcus Lee",
      "Elena Ruiz",
      "Aisha Khan",
    ]);
  });
});

describe("mostUrgent", () => {
  it("picks whoever most needs help, or the first name when all is calm", () => {
    expect(mostUrgent(DELAYED)?.traveler).toBe("Marcus Lee");
    expect(mostUrgent(CALM)?.traveler).toBe("Priya Shah");
    expect(mostUrgent([])).toBeUndefined();
  });
});

describe("optionsFor", () => {
  it("keeps one traveler's flights, earliest first", () => {
    expect(optionsFor("Marcus Lee", OPTIONS).map((o) => o.flight)).toEqual([
      "AX 514",
      "AX 516",
    ]);
    expect(optionsFor("Priya Shah", OPTIONS)).toEqual([]);
  });
});

describe("connectionAnswer", () => {
  it("tells a support agent who to rebook and onto what", () => {
    expect(
      connectionAnswer(MARCUS, optionsFor("Marcus Lee", OPTIONS), "agent"),
    ).toBe(
      "Marcus Lee will miss AX 512 by 10 min. Rebook on AX 514 at 16:40 (1 seat left) or AX 516 at 18:15 (12 seats left).",
    );
  });

  it("speaks to the guest directly", () => {
    expect(
      connectionAnswer(MARCUS, optionsFor("Marcus Lee", OPTIONS), "guest"),
    ).toBe(
      "You will miss AX 512 by 10 min. You can move to AX 514 at 16:40 (1 seat left) or AX 516 at 18:15 (12 seats left).",
    );
    expect(connectionAnswer(PRIYA, [], "guest")).toBe(
      "You're on track: you have 105 min to make AX 718.",
    );
  });

  it("offers a backup when the connection is only at risk", () => {
    expect(
      connectionAnswer(ELENA, optionsFor("Elena Ruiz", OPTIONS), "agent"),
    ).toBe(
      "Elena Ruiz has only 35 min to make AX 640. Backup: AX 642 at 17:05 (2 seats left).",
    );
    expect(
      connectionAnswer(ELENA, optionsFor("Elena Ruiz", OPTIONS), "guest"),
    ).toBe(
      "It's tight: you have only 35 min to make AX 640. If you miss it, you can take AX 642 at 17:05 (2 seats left).",
    );
  });

  it("says so when no later flight has seats", () => {
    expect(connectionAnswer(AISHA, [], "agent")).toBe(
      "Aisha Khan has only 40 min to make AX 718. No later flight there has seats right now.",
    );
    expect(connectionAnswer(MARCUS, [], "guest")).toBe(
      "You will miss AX 512 by 10 min. No later flight there has seats right now.",
    );
  });

  it("says nothing about options for someone on track", () => {
    expect(connectionAnswer(TOM, [], "agent")).toBe(
      "Tom Becker is on track, with 55 min to make AX 512.",
    );
  });
});

describe("nameCandidates", () => {
  it("offers every pair and triple of words, capitalized like a name", () => {
    expect(nameCandidates("can marcus LEE make it?")).toEqual(
      expect.arrayContaining(["Marcus Lee", "Can Marcus Lee", "Lee Make It"]),
    );
  });

  it("copes with possessives, sentence ends and initials", () => {
    expect(nameCandidates("What are Aisha Khan's options?")).toContain(
      "Aisha Khan",
    );
    expect(nameCandidates("I'm Marcus Lee. Will I make it?")).toContain(
      "Marcus Lee",
    );
    expect(nameCandidates("Is Ana B. Silva ok")).toContain("Ana B. Silva");
  });

  it("finds nothing in a single word", () => {
    expect(nameCandidates("help")).toEqual([]);
  });
});

describe("findNamed", () => {
  it("matches a traveler whatever the capitals", () => {
    expect(findNamed("is marcus lee ok?", [PRIYA, MARCUS])).toBe(MARCUS);
    expect(findNamed("is anyone ok?", [PRIYA, MARCUS])).toBeUndefined();
  });
});

describe("overviewAnswer", () => {
  it("says so when everyone is on track", () => {
    expect(
      overviewAnswer({ "will miss": 0, "at risk": 0, "on track": 500_005 }, []),
    ).toBe("All 500,005 connections are on track right now.");
  });

  it("counts everyone and names the worst off first", () => {
    expect(
      overviewAnswer({ "will miss": 1, "at risk": 1, "on track": 500_003 }, [
        AISHA,
        MARCUS,
      ]),
    ).toBe(
      "2 of 500,005 travelers are not on track. Marcus Lee will miss AX 512 by 10 min; Aisha Khan has only 40 min to make AX 718.",
    );
  });
});

describe("scriptedAnswer", () => {
  const counts = { "will miss": 1, "at risk": 1, "on track": 500_003 };
  const base = {
    counts,
    rows: [AISHA, MARCUS],
    options: [] as OptionRow[],
    audience: "agent" as const,
  };

  it("answers about the traveler the question names", () => {
    const answer = scriptedAnswer({
      ...base,
      question: "can marcus lee make it",
    });
    expect(answer.subject).toBe("Marcus Lee");
    expect(answer.status).toBe("will miss");
    expect(answer.text).toContain("Marcus Lee will miss AX 512");
  });

  it("keeps talking about the same traveler in a follow-up", () => {
    const answer = scriptedAnswer({
      ...base,
      question: "what are the options?",
      subject: "Aisha Khan",
    });
    expect(answer.subject).toBe("Aisha Khan");
    expect(answer.text).toContain("Aisha Khan has only 40 min");
  });

  it("gives the overview when asked about everyone", () => {
    const answer = scriptedAnswer({
      ...base,
      question: "Who will miss their connection?",
      subject: "Aisha Khan",
    });
    expect(answer.text).toContain("2 of 500,005 travelers");
    expect(answer.status).toBe("will miss");
  });

  it("asks a guest who they are", () => {
    const answer = scriptedAnswer({
      ...base,
      audience: "guest",
      question: "will I make it?",
    });
    expect(answer.text).toMatch(/^Tell me your name/);
  });
});
