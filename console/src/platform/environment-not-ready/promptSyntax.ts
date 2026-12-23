// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

/** What a piece of a line of the agent prompt's code is. */
export type PromptTokenKind =
  "command" | "option" | "string" | "label" | "name" | "placeholder";

export interface PromptToken {
  text: string;
  /** Left out for plain text. */
  kind?: PromptTokenKind;
}

// Something the reader has to fill in, such as [YOUR HOST].
const PLACEHOLDER = /(\[YOUR [A-Z ]+\])/;

const PIECES = new RegExp(
  [
    // A quoted string, which may hold a placeholder.
    `("[^"]*"|'[^']*')`,
    // A URL, which may hold one too.
    `(https?://(?:\\[YOUR [A-Z ]+\\]|\\S)+)`,
    // An option: -y, --skill.
    `(--?[A-Za-z][\\w-]*)`,
    // A label at the start of a line: "sources:", "view:".
    `(^[a-z]+:(?=\\s))`,
    // An object's name with its schema: gaming.players.
    `([A-Za-z_]\\w*(?:\\.[A-Za-z_]\\w*)+)`,
  ].join("|"),
  "g",
);
const KINDS: PromptTokenKind[] = [
  "string",
  "string",
  "option",
  "label",
  "name",
];

/** A string or a URL, with any placeholder inside it marked on its own. */
function withPlaceholders(text: string): PromptToken[] {
  return text
    .split(PLACEHOLDER)
    .filter(Boolean)
    .map((part) => ({
      text: part,
      kind: PLACEHOLDER.test(part) ? "placeholder" : "string",
    }));
}

/**
 * Splits one line of the prompt's code into pieces to colour. Joined back
 * together, the pieces are the line exactly as it was.
 */
export function tokenizePromptCode(line: string): PromptToken[] {
  const tokens: PromptToken[] = [];
  let position = 0;
  const plainUpTo = (end: number) => {
    if (end > position) tokens.push({ text: line.slice(position, end) });
    position = end;
  };

  for (const match of line.matchAll(PIECES)) {
    const start = match.index ?? 0;
    const kind =
      KINDS[match.slice(1).findIndex((group) => group !== undefined)];
    // A hyphen inside a word, as in agent-skills, does not start an option.
    if (kind === "option" && start > 0 && !/\s/.test(line[start - 1])) {
      continue;
    }
    plainUpTo(start);
    tokens.push(
      ...(kind === "string"
        ? withPlaceholders(match[0])
        : [{ text: match[0], kind }]),
    );
    position = start + match[0].length;
  }
  plainUpTo(line.length);

  // A line that starts with a plain word starts with a command: npx, psql.
  const [first] = tokens;
  const command =
    first && !first.kind ? first.text.match(/^[a-z]\w*(?=\s)/) : null;
  if (first && command) {
    tokens.splice(
      0,
      1,
      { text: command[0], kind: "command" },
      { text: first.text.slice(command[0].length) },
    );
  }
  return tokens;
}
