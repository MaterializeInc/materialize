// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import {
  Button,
  Code,
  HStack,
  Spinner,
  Text,
  useTheme,
  VStack,
} from "@chakra-ui/react";
import { useAtomValue } from "jotai";
import React from "react";

import { useGetView } from "~/components/CommandBlock/provider";
import { MaterializeTheme } from "~/theme";

import { AssistantOutput as AssistantOutputType } from "../store/shell";
import SyntaxHighlightedBlock from "../SyntaxHighlightedBlock";
import { AssistantAnswer, AssistantLookup, AssistantStep } from "./assistant";
import { localModelAtom, LocalModelState } from "./localModel";

const STEP_LABELS: Record<AssistantStep, string> = {
  reading: "Reading the catalog",
  thinking: "Thinking",
  querying: "Running a query",
  checking: "Checking the statement with Materialize",
};

const describeProgress = (
  model: LocalModelState,
  step: AssistantStep | undefined,
) => {
  if (model.status === "downloading") {
    return `Downloading the browser's model, ${Math.round(model.progress * 100)}%`;
  }
  if (model.status === "starting") return "Loading the browser's model";
  return step ? STEP_LABELS[step] : "Starting";
};

const describeCheck = ({ check, checkError }: AssistantAnswer) => {
  switch (check) {
    case "passed":
      return "Materialize can plan this statement.";
    case "failed":
      return `Materialize rejects this statement: ${checkError}`;
    case "skipped":
      return "This statement was not checked against Materialize.";
  }
};

const describeLookup = ({ rowCount, error }: AssistantLookup) =>
  error ?? `${rowCount} ${rowCount === 1 ? "row" : "rows"}`;

export interface AssistantOutputProps {
  output: AssistantOutputType;
}

const AssistantOutput = ({ output }: AssistantOutputProps) => {
  const { colors } = useTheme<MaterializeTheme>();
  const model = useAtomValue(localModelAtom);
  const getView = useGetView();
  const { answer } = output;

  const insert = (statement: string) => {
    const view = getView();
    if (!view) return;
    const value = `${statement};`;
    view.dispatch({
      changes: { from: 0, to: view.state.doc.length, insert: value },
      selection: { anchor: value.length },
    });
    view.focus();
  };

  return (
    <VStack alignItems="flex-start" width="100%" spacing="3" px="3">
      <Text textStyle="text-ui-med" color={colors.foreground.secondary}>
        {output.title}
      </Text>
      {output.status === "working" && (
        <HStack>
          <Spinner size="sm" />
          <Text textStyle="text-base">
            {describeProgress(model, output.step)}
          </Text>
        </HStack>
      )}
      {output.status === "failed" && (
        <Text textStyle="text-base" color={colors.accent.red}>
          {output.error}
        </Text>
      )}
      {answer && (
        <>
          {answer.explanation && (
            <Text textStyle="text-base" whiteSpace="pre-wrap">
              {answer.explanation}
            </Text>
          )}
          {answer.sql && (
            <>
              <SyntaxHighlightedBlock
                value={answer.sql}
                containerProps={{ width: "100%", overflow: "auto" }}
              />
              <Text
                textStyle="text-small"
                color={
                  answer.check === "failed"
                    ? colors.accent.red
                    : colors.foreground.secondary
                }
              >
                {describeCheck(answer)}
              </Text>
              <Button
                variant="tertiary"
                size="sm"
                onClick={() => insert(answer.sql ?? "")}
              >
                Insert into prompt
              </Button>
            </>
          )}
          {answer.lookups.length > 0 && (
            <VStack alignItems="flex-start" spacing="1" width="100%">
              <Text textStyle="text-small" color={colors.foreground.secondary}>
                Read-only queries it ran:
              </Text>
              {answer.lookups.map((lookup, index) => (
                <Code
                  key={index}
                  whiteSpace="pre-wrap"
                  fontSize="xs"
                  color={colors.foreground.secondary}
                >
                  {`${lookup.sql}\n-- ${describeLookup(lookup)}`}
                </Code>
              ))}
            </VStack>
          )}
          <Text textStyle="text-small" color={colors.foreground.tertiary}>
            Written by the language model built into your browser, which can be
            wrong. It only ran the read-only queries shown here.
          </Text>
        </>
      )}
    </VStack>
  );
};

export default AssistantOutput;
