// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

/**
 * @module
 * What the demo's connection desk says when no model is available. It reads
 * the two live views and these functions turn a question and the rows into an
 * answer, so the answers are exact and can be tested.
 */

import { Tier } from "./constants";
import { formatCount } from "./liveStats";
import { ConnectionRiskRow, ConnectionStatus, OptionRow } from "./sql";

/** Who the answer is for: someone helping the traveler, or the traveler. */
export type Audience = "agent" | "guest";

export const AUDIENCES: ReadonlyArray<{ id: Audience; label: string }> = [
  { id: "agent", label: "Support agent" },
  { id: "guest", label: "Guest" },
];

/**
 * How the desk is told to answer for each audience. The user can edit the
 * text; a model follows it, and the scripted answers follow the audience.
 */
export const INSTRUCTION_PRESETS: Record<Audience, string> = {
  agent:
    "You are helping a support agent at the connection desk. Refer to travelers by name. Be brief and say what to do next.",
  guest:
    'You are talking to the traveler themselves. Speak to them as "you", be reassuring, and tell them their options.',
};

const TIER_RANK: Record<Tier, number> = { Platinum: 0, Gold: 1, Basic: 2 };

/** Travelers who will miss their connection, by name. */
export function willMiss(rows: ConnectionRiskRow[]) {
  return rows
    .filter((row) => row.status === "will miss")
    .sort((a, b) => a.traveler.localeCompare(b.traveler));
}

/**
 * Everyone not on track. Missed connections come first, and within the same
 * status the higher tier does.
 */
export function inTrouble(rows: ConnectionRiskRow[]) {
  return rows
    .filter((row) => row.status !== "on track")
    .sort((a, b) =>
      a.status === b.status
        ? TIER_RANK[a.tier] - TIER_RANK[b.tier] ||
          a.traveler.localeCompare(b.traveler)
        : a.status === "will miss"
          ? -1
          : 1,
    );
}

/** The traveler to show first: whoever most needs help. */
export function mostUrgent(rows: ConnectionRiskRow[]) {
  return (
    inTrouble(rows)[0] ??
    [...rows].sort((a, b) => a.traveler.localeCompare(b.traveler))[0]
  );
}

/** A traveler's later flights, earliest departure first. */
export function optionsFor(traveler: string, options: OptionRow[]) {
  return options
    .filter((option) => option.traveler === traveler)
    .sort((a, b) => a.departs.localeCompare(b.departs));
}

const describeOptions = (options: OptionRow[]) =>
  options
    .slice(0, 2)
    .map(
      (o) =>
        `${o.flight} at ${o.departs} (${o.seatsLeft} ${o.seatsLeft === 1 ? "seat" : "seats"} left)`,
    )
    .join(" or ");

const NO_OPTIONS = "No later flight there has seats right now.";

/**
 * Whether a traveler will make their connection and, if that is in doubt,
 * which later flights they could take. `options` are that traveler's only.
 */
export function connectionAnswer(
  row: ConnectionRiskRow,
  options: OptionRow[],
  audience: Audience,
): string {
  const isGuest = audience === "guest";
  const later = describeOptions(options);

  switch (row.status) {
    case "on track":
      return isGuest
        ? `You're on track: you have ${row.layoverMin} min to make ${row.outbound}.`
        : `${row.traveler} is on track, with ${row.layoverMin} min to make ${row.outbound}.`;
    case "at risk": {
      const backup = !later
        ? NO_OPTIONS
        : isGuest
          ? `If you miss it, you can take ${later}.`
          : `Backup: ${later}.`;
      return isGuest
        ? `It's tight: you have only ${row.layoverMin} min to make ${row.outbound}. ${backup}`
        : `${row.traveler} has only ${row.layoverMin} min to make ${row.outbound}. ${backup}`;
    }
    case "will miss": {
      const rebook = !later
        ? NO_OPTIONS
        : isGuest
          ? `You can move to ${later}.`
          : `Rebook on ${later}.`;
      return isGuest
        ? `You will miss ${row.outbound} by ${-row.layoverMin} min. ${rebook}`
        : `${row.traveler} will miss ${row.outbound} by ${-row.layoverMin} min. ${rebook}`;
    }
  }
}

const capitalize = (word: string) =>
  word.charAt(0).toUpperCase() + word.slice(1);

/**
 * Every run of two or three words in the question, capitalized the way a
 * name is: the names it might mention. The desk looks these up in the view's
 * index instead of reading every row to find out who is meant.
 */
export function nameCandidates(question: string): string[] {
  const words = (question.match(/[\p{L}.-]+/gu) ?? []).map((word) =>
    // Keeps the dot of an initial ("B.") but not the end of a sentence.
    capitalize(
      (word.length > 2 ? word.replace(/[.-]+$/, "") : word).toLowerCase(),
    ),
  );
  const phrases = new Set<string>();
  for (let i = 0; i < words.length - 1; i++) {
    phrases.add(`${words[i]} ${words[i + 1]}`);
    if (i < words.length - 2) {
      phrases.add(`${words[i]} ${words[i + 1]} ${words[i + 2]}`);
    }
  }
  return [...phrases].slice(0, 40);
}

/** The traveler a question names, if the rows read for it include one. */
export function findNamed(question: string, rows: ConnectionRiskRow[]) {
  const phrases = new Set(nameCandidates(question));
  return rows.find((row) => phrases.has(row.traveler));
}

const OVERVIEW =
  /\b(who|whom|anyone|anybody|everyone|everybody|how many|which travell?ers|all|overview|summary)\b/i;

const describeTrouble = (row: ConnectionRiskRow) =>
  row.status === "will miss"
    ? `${row.traveler} will miss ${row.outbound} by ${-row.layoverMin} min`
    : `${row.traveler} has only ${row.layoverMin} min to make ${row.outbound}`;

/** Where things stand across every connection in the view. */
export function overviewAnswer(
  counts: Record<ConnectionStatus, number>,
  rows: ConnectionRiskRow[],
): string {
  const total = counts["will miss"] + counts["at risk"] + counts["on track"];
  const troubled = counts["will miss"] + counts["at risk"];
  if (troubled === 0) {
    return `All ${formatCount(total)} connections are on track right now.`;
  }
  const named = inTrouble(rows);
  const shown = named.slice(0, 2).map(describeTrouble).join("; ");
  const more = troubled - Math.min(named.length, 2);
  return `${formatCount(troubled)} of ${formatCount(total)} travelers ${troubled === 1 ? "is" : "are"} not on track. ${shown}${more > 0 ? `; and ${formatCount(more)} more` : ""}.`;
}

export interface DeskAnswer {
  text: string;
  /** The traveler the answer is about, kept for follow-up questions. */
  subject?: string;
  /** The worst status the answer reports, for how urgent it should look. */
  status?: ConnectionStatus;
}

/**
 * Answers a question without a model: about the traveler it names, else about
 * the one already being discussed, else with where everyone stands.
 */
export function scriptedAnswer({
  question,
  counts,
  rows,
  options,
  audience,
  subject,
}: {
  question: string;
  counts: Record<ConnectionStatus, number>;
  rows: ConnectionRiskRow[];
  options: OptionRow[];
  audience: Audience;
  /** The traveler the last answer was about. */
  subject?: string;
}): DeskAnswer {
  const named = findNamed(question, rows);
  const row =
    named ??
    (OVERVIEW.test(question)
      ? undefined
      : rows.find((r) => r.traveler === subject));
  if (row) {
    return {
      text: connectionAnswer(row, optionsFor(row.traveler, options), audience),
      subject: row.traveler,
      status: row.status,
    };
  }
  const worst = inTrouble(rows)[0];
  const overview = overviewAnswer(counts, rows);
  return {
    text:
      audience === "guest" && !OVERVIEW.test(question)
        ? `Tell me your name and I'll look up your connection. ${overview}`
        : overview,
    subject,
    status: worst?.status ?? "on track",
  };
}
