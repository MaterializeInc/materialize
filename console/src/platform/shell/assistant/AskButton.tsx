// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { Button, Tooltip } from "@chakra-ui/react";
import React from "react";

import { useGetView } from "~/components/CommandBlock/provider";

import { LocalModelState, useLocalModel } from "./localModel";

const ASK_PREFIX = "\\ask ";

const describe = ({ status, error }: LocalModelState) => {
  switch (status) {
    case "unknown":
      return "Checking whether this browser has a built-in language model.";
    case "unsupported":
      return "This browser does not offer a built-in language model to this page. It needs desktop Chrome with the Prompt API, which may have to be turned on under chrome://flags (prompt-api-for-gemini-nano).";
    case "downloadable":
      return "Ask for a SQL statement in plain language. The first question downloads Chrome's built-in model, which takes a while.";
    case "failed":
      return `The browser's model could not be started. ${error ?? ""}`;
    default:
      return "Ask for a SQL statement in plain language. The model runs in your browser, and nothing it writes is run.";
  }
};

/**
 * Starts a question to the browser's model in the prompt. Always shown, and
 * disabled with the reason where there is no model.
 */
const AskButton = () => {
  const model = useLocalModel();
  const getView = useGetView();
  const isDisabled =
    model.status === "unknown" || model.status === "unsupported";

  const startQuestion = () => {
    const view = getView();
    if (!view) return;
    view.dispatch({
      changes: { from: 0, to: view.state.doc.length, insert: ASK_PREFIX },
      selection: { anchor: ASK_PREFIX.length },
    });
    view.focus();
  };

  return (
    <Tooltip label={describe(model)}>
      {/* A disabled button fires no pointer events, so the tooltip hangs on a wrapper. */}
      <span>
        <Button
          flexShrink="0"
          variant="secondary"
          borderRadius="3xl"
          size="sm"
          isDisabled={isDisabled}
          onClick={startQuestion}
        >
          Ask
        </Button>
      </span>
    </Tooltip>
  );
};

export default AskButton;
