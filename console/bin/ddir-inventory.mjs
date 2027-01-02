#!/usr/bin/env node
import { readdirSync, readFileSync } from "node:fs";

import ts from "typescript";

const sites = [];
const functions = new Set([
  "executeSqlV2",
  "executeSql",
  "useSqlTyped",
  "useSql",
  "buildSubscribeQuery",
  "useSubscribe",
  "useGlobalSubscribeCollection",
  "useScopedSubscribeCollection",
]);
for (const name of readdirSync("src", { recursive: true }).sort()) {
  if (
    !/\.tsx?$/.test(name) ||
    /(^|\/)(mocks|test|__fixtures__)\/|\.(test|stories|spec|d)\./.test(name)
  )
    continue;
  const path = "src/" + name;
  const source = readFileSync(path, "utf8");
  if (!/executeSql|useSql|[Ss]ubscribe|refetchInterval|\.send\(/.test(source))
    continue;
  const file = ts.createSourceFile(path, source, ts.ScriptTarget.Latest, true);
  function visit(node) {
    const record = (kind, mode) => {
      const { line } = file.getLineAndCharacterOfPosition(node.getStart(file));
      sites.push({ path, line: line + 1, kind, mode });
    };
    if (ts.isCallExpression(node)) {
      const callee = node.expression.getText(file);
      if (functions.has(callee) || /^useSql[A-Z]/.test(callee)) {
        const opts = node.arguments[0];
        const live =
          opts &&
          ts.isObjectLiteralExpression(opts) &&
          opts.properties.some((p) => p.name?.getText(file) === "live");
        record(
          callee,
          live ? "ddir" : /Subscribe/.test(callee) ? "stream" : "inspect",
        );
      } else if (callee.endsWith(".send")) record("send", "inspect");
    }
    if (
      ts.isPropertyAssignment(node) &&
      node.name.getText(file) === "refetchInterval"
    ) {
      record(
        "timer",
        /pollUnlessLive|isLiveRead/.test(node.initializer.getText(file))
          ? "fallback"
          : "inspect",
      );
    }
    ts.forEachChild(node, visit);
  }
  visit(file);
}
if (process.argv.includes("--json"))
  process.stdout.write(JSON.stringify(sites, null, 2) + "\n");
else {
  const counts = {};
  for (const { kind, mode } of sites) {
    const key = kind + " " + mode;
    counts[key] = (counts[key] ?? 0) + 1;
  }
  for (const key of Object.keys(counts).sort())
    process.stdout.write(key + " " + counts[key] + "\n");
}
