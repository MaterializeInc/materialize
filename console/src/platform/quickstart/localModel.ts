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
 * The model behind the demo's ops agent, when the browser has one. Chrome
 * ships a small language model that pages reach through the Prompt API
 * (`LanguageModel`). Where it exists the agent answers typed questions with
 * it; everywhere else the agent's answers are the scripted ones in `agent.ts`.
 *
 * The model's job is kept narrow. It never writes SQL or picks what to read:
 * the console reads the two views with the same tool call a connected MCP
 * client makes, and the model only turns those few rows into an answer.
 */

import { atom, useAtomValue } from "jotai";
import React from "react";

import { getStore } from "~/jotai";

import {
  AT_RISK_BELOW_MINUTES,
  LIVE_VIEW_NAME,
  OPTIONS_VIEW_NAME,
} from "./constants";
import { ConnectionRiskRow, ConnectionStatus, OptionRow } from "./sql";

/** What `LanguageModel.availability()` resolves to. */
export type ModelAvailability =
  "unavailable" | "downloadable" | "downloading" | "available";

export interface LanguageModelSession {
  prompt(input: string, options?: { signal?: AbortSignal }): Promise<string>;
  clone(): Promise<LanguageModelSession>;
  destroy(): void;
}

interface DownloadProgressEvent {
  /** The fraction downloaded, from 0 to 1. */
  loaded: number;
}

interface LanguageModelOptions {
  expectedInputs: Array<{ type: "text"; languages: string[] }>;
  expectedOutputs: Array<{ type: "text"; languages: string[] }>;
}

/** The part of the Prompt API the quickstart uses. */
export interface LanguageModelFactory {
  availability(options: LanguageModelOptions): Promise<ModelAvailability>;
  create(
    options: LanguageModelOptions & {
      initialPrompts: Array<{ role: "system"; content: string }>;
      monitor?: (monitor: {
        addEventListener(
          type: "downloadprogress",
          listener: (event: DownloadProgressEvent) => void,
        ): void;
      }) => void;
    },
  ): Promise<LanguageModelSession>;
}

const MODEL_OPTIONS: LanguageModelOptions = {
  expectedInputs: [{ type: "text", languages: ["en"] }],
  expectedOutputs: [{ type: "text", languages: ["en"] }],
};

export const SYSTEM_PROMPT = `You work at the connection desk of an airline's hub airport. With each question you are given live data: how many travelers have each status, the travelers who are not on track or who the question names, and the later flights those travelers could be moved to.
layover_min is the minutes between a traveler's two flights after current delays; a negative number means the connection is missed by that many minutes. status is "will miss", "at risk" (under ${AT_RISK_BELOW_MINUTES} minutes) or "on track".
Each question comes with instructions on how to answer. Follow them.
Answer in one to three short plain sentences. Use only the data you are given: never invent travelers, flights, times or seat counts. If the data cannot answer the question, say so.`;

/** The longest question passed to the model. */
export const MAX_QUESTION_LENGTH = 200;
/** The longest instructions passed to the model. */
export const MAX_INSTRUCTIONS_LENGTH = 400;

export interface PromptContext {
  /** How to answer, as the user set it. */
  instructions: string;
  counts: Record<ConnectionStatus, number>;
  rows: ConnectionRiskRow[];
  options: OptionRow[];
  /** The traveler the question is about, named in it or carried over. */
  subject?: string;
}

export function buildPrompt(
  question: string,
  { instructions, counts, rows, options, subject }: PromptContext,
) {
  const connections = rows.slice(0, 12).map((row) => ({
    traveler: row.traveler,
    tier: row.tier,
    inbound: row.inbound,
    outbound: row.outbound,
    layover_min: row.layoverMin,
    status: row.status,
  }));
  const shown = new Set(connections.map((c) => c.traveler));
  const later = options
    .filter((o) => shown.has(o.traveler))
    .slice(0, 30)
    .map((o) => ({
      traveler: o.traveler,
      flight: o.flight,
      departs: o.departs,
      layover_min: o.layoverMin,
      seats_left: o.seatsLeft,
    }));
  return [
    `Instructions: ${instructions.trim().slice(0, MAX_INSTRUCTIONS_LENGTH)}`,
    `Travelers by status (from ${LIVE_VIEW_NAME}): ${JSON.stringify(counts)}`,
    `Travelers not on track or named in the question (from ${LIVE_VIEW_NAME}): ${connections.length > 0 ? JSON.stringify(connections) : "none"}`,
    `Later flights with seats (from ${OPTIONS_VIEW_NAME}): ${later.length > 0 ? JSON.stringify(later) : "none"}`,
    ...(subject ? [`The traveler being discussed: ${subject}`] : []),
    "",
    `Question: ${question.trim().slice(0, MAX_QUESTION_LENGTH)}`,
  ].join("\n");
}

export type LocalModelStatus =
  /** Not checked yet. */
  | "unknown"
  /** This browser has no built-in model, or the device cannot run it. */
  | "unsupported"
  /** The browser can fetch the model, after a click on the page. */
  | "downloadable"
  | "downloading"
  /** The model is on the machine and the browser is loading it. */
  | "starting"
  | "ready"
  | "failed";

export interface LocalModelState {
  status: LocalModelStatus;
  /** The fraction downloaded, from 0 to 1, while downloading. */
  progress: number;
  /** Why the model could not be used, when it failed. */
  error?: string;
}

export const localModelAtom = atom<LocalModelState>({
  status: "unknown",
  progress: 0,
});

let session: Promise<LanguageModelSession> | undefined;

const getFactory = () =>
  (globalThis as { LanguageModel?: LanguageModelFactory }).LanguageModel;

const setState = (state: Partial<LocalModelState>) =>
  getStore().set(localModelAtom, (previous) => ({ ...previous, ...state }));

/**
 * Gets the browser's model ready, downloading it first if needed. The browser
 * only starts a download in response to a click or key press, so call this
 * from an event handler. Safe to call repeatedly; it never throws.
 */
export async function prepareLocalModel(): Promise<void> {
  const factory = getFactory();
  if (!factory) {
    setState({ status: "unsupported" });
    return;
  }
  if (session) return;
  try {
    const availability = await factory.availability(MODEL_OPTIONS);
    if (availability === "unavailable") {
      setState({ status: "unsupported" });
      return;
    }
    if (session) return;
    const needsDownload = availability !== "available";
    if (needsDownload && !navigator.userActivation?.isActive) {
      setState({ status: "downloadable" });
      return;
    }
    setState(
      needsDownload
        ? { status: "downloading", progress: 0, error: undefined }
        : { status: "starting", error: undefined },
    );
    session = factory.create({
      ...MODEL_OPTIONS,
      initialPrompts: [{ role: "system", content: SYSTEM_PROMPT }],
      monitor: (monitor) =>
        monitor.addEventListener("downloadprogress", (event) => {
          // A model already on the machine reports progress too. Only a
          // real download is shown as one.
          if (getStore().get(localModelAtom).status === "downloading") {
            setState({ progress: event.loaded });
          }
        }),
    });
    await session;
    setState({ status: "ready", progress: 1 });
  } catch (e) {
    session = undefined;
    setState({
      status: "failed",
      error: e instanceof Error ? `${e.name}: ${e.message}` : String(e),
    });
  }
}

/**
 * Answers a prompt from {@link buildPrompt} with the browser's model. Each
 * question starts from a fresh copy of the session, so earlier questions and
 * older rows cannot leak into the answer.
 */
export async function askLocalModel(
  prompt: string,
  signal?: AbortSignal,
): Promise<string> {
  if (!session) throw new Error("The local model is not ready.");
  const copy = await (await session).clone();
  try {
    const answer = await copy.prompt(prompt, { signal });
    return answer.trim();
  } finally {
    copy.destroy();
  }
}

/** Forgets the session, for tests. */
export function resetLocalModel() {
  session = undefined;
  getStore().set(localModelAtom, { status: "unknown", progress: 0 });
}

/**
 * The state of the browser's model. Checking is free, so it happens as soon
 * as the tour is on screen; a download waits for {@link prepareLocalModel} to
 * be called from a click.
 */
export function useLocalModel(): LocalModelState {
  React.useEffect(() => {
    prepareLocalModel();
  }, []);
  return useAtomValue(localModelAtom);
}
