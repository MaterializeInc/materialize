// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { execFileSync } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";

interface HeaderGroup {
  source: string;
  has?: { type: string; value: string }[];
  headers: { key: string; value: string }[];
}

const PAGE_SOURCE = "/(.*)";

/** Runs the script in a temporary directory, since it writes to the cwd. */
function generateHeaderGroups(): HeaderGroup[] {
  const cwd = mkdtempSync(path.join(tmpdir(), "vercel-csp-"));
  try {
    execFileSync(
      process.execPath,
      [path.resolve("bin/apply-vercel-csp.js"), "--sentry-release=test"],
      { cwd },
    );
    return JSON.parse(readFileSync(path.join(cwd, "vercel.json"), "utf8"))
      .headers;
  } finally {
    rmSync(cwd, { recursive: true });
  }
}

/** The headers of a page on `host`. The last matching group wins. */
function pageHeaders(groups: HeaderGroup[], host: string) {
  const group = groups.findLast(
    ({ source, has = [] }) =>
      source === PAGE_SOURCE &&
      has.every(({ value }) => new RegExp(`^${value}$`).test(host)),
  );
  return Object.fromEntries(
    group?.headers.map(({ key, value }) => [key, value]) ?? [],
  );
}

describe("apply-vercel-csp", () => {
  let groups: HeaderGroup[];

  beforeAll(() => {
    groups = generateHeaderGroups();
  });

  it.each([
    ["console.materialize.com", "strict-origin"],
    ["staging.console.materialize.com", "strict-origin"],
    ["console-git-my-branch.preview.console.materialize.com", "strict-origin"],
    ["internal.console.materialize.com", "no-referrer"],
    ["console-git-my-branch.internal.console.materialize.com", "no-referrer"],
    ["loadtest.console.materialize.com", "no-referrer"],
    ["staging-console.materialize.com", "no-referrer"],
    ["unknown.example.com", "no-referrer"],
  ])("sends the right Referrer-Policy on %s", (host, policy) => {
    const headers = pageHeaders(groups, host);
    expect(headers["Referrer-Policy"]).toBe(policy);
    expect(headers["Content-Security-Policy"]).toBeTruthy();
  });

  it("keeps no-referrer on static assets", () => {
    const assets = groups.find(({ source }) => source.includes(":ext("));
    expect(assets?.headers).toContainEqual({
      key: "Referrer-Policy",
      value: "no-referrer",
    });
  });
});
