// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { useAtomCallback } from "jotai/utils";
import React from "react";

import { parseSearchPath } from "~/api/materialize";
import { Error as MaterializeError } from "~/api/materialize/types";

import {
  AssistantOutput,
  createDefaultAssistantOutput,
  historyItemAtom,
  SessionParameters,
  shellStateAtom,
} from "../store/shell";
import useShellWebsocket from "../useShellWebsocket";
import {
  askForSql,
  AssistantAnswer,
  AssistantSession,
  AssistantStep,
  explainError,
} from "./assistant";
import {
  localModelAtom,
  LocalModelState,
  prepareLocalModel,
} from "./localModel";

const toSession = (parameters: SessionParameters): AssistantSession => ({
  cluster: parameters.cluster,
  database: parameters.database,
  schema: parseSearchPath(parameters.search_path)[0],
});

const describeUnavailable = ({ status, error }: LocalModelState) =>
  status === "failed"
    ? `The browser's model could not be started. ${error ?? ""}`.trim()
    : "This needs the language model built into Chrome, which this browser or device does not have.";

const firstLine = (text: string) => {
  const [line, ...rest] = text.trim().split("\n");
  return rest.length > 0 ? `${line} ...` : line;
};

type Work = (
  session: AssistantSession,
  onStep: (step: AssistantStep) => void,
) => Promise<AssistantAnswer>;

/**
 * Asks the browser's model, showing the request and then its answer in the
 * Shell's history.
 *
 * NOTE: call `ask` and `explain` directly from a click or key handler. A
 * first use downloads the model, which the browser only allows then.
 */
export function useAssistant() {
  const { commitToHistory } = useShellWebsocket();

  const run = useAtomCallback(
    React.useCallback(
      async (get, set, title: string, work: Work) => {
        // Before the first await, while the browser still counts the user's
        // click or key press as active.
        const ready = prepareLocalModel();
        const item = createDefaultAssistantOutput(title);
        const update = (patch: Partial<AssistantOutput>) =>
          set(historyItemAtom(item.historyId), (previous) =>
            previous?.kind === "assistant"
              ? { ...previous, ...patch }
              : previous,
          );
        await commitToHistory(item);
        try {
          if (!(await ready)) {
            update({
              status: "failed",
              error: describeUnavailable(get(localModelAtom)),
            });
            return;
          }
          const answer = await work(
            toSession(get(shellStateAtom).sessionParameters),
            (step) => update({ step }),
          );
          update({ status: "done", answer });
        } catch (e) {
          update({
            status: "failed",
            error: e instanceof Error ? e.message : String(e),
          });
        }
      },
      [commitToHistory],
    ),
  );

  return React.useMemo(
    () => ({
      ask: (question: string) =>
        run(`Ask: ${question}`, (session, onStep) =>
          askForSql({ question, session, onStep }),
        ),
      explain: (command: string, error: MaterializeError) =>
        run(`Explain the error in: ${firstLine(command)}`, (session, onStep) =>
          explainError({ command, error, session, onStep }),
        ),
    }),
    [run],
  );
}
