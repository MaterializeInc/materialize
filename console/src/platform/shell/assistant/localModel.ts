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
 * The language model built into the browser, where there is one. Chrome ships
 * a small model that pages reach through the Prompt API (`LanguageModel`). It
 * runs on the user's machine, so nothing typed into it leaves the browser.
 */

import { atom, useAtomValue } from "jotai";
import React from "react";

import { getStore } from "~/jotai";

/** What `LanguageModel.availability()` resolves to. */
export type ModelAvailability =
  "unavailable" | "downloadable" | "downloading" | "available";

export interface LanguageModelSession {
  prompt(
    input: string,
    options?: { signal?: AbortSignal; responseConstraint?: object },
  ): Promise<string>;
  destroy(): void;
}

interface LanguageModelOptions {
  expectedInputs: Array<{ type: "text"; languages: string[] }>;
  expectedOutputs: Array<{ type: "text"; languages: string[] }>;
}

/** The part of the Prompt API the Shell uses. */
export interface LanguageModelFactory {
  availability(options: LanguageModelOptions): Promise<ModelAvailability>;
  create(
    options: LanguageModelOptions & {
      initialPrompts?: Array<{ role: "system"; content: string }>;
      monitor?: (monitor: {
        addEventListener(
          type: "downloadprogress",
          listener: (event: { loaded: number }) => void,
        ): void;
      }) => void;
    },
  ): Promise<LanguageModelSession>;
}

const MODEL_OPTIONS: LanguageModelOptions = {
  expectedInputs: [{ type: "text", languages: ["en"] }],
  expectedOutputs: [{ type: "text", languages: ["en"] }],
};

export type LocalModelStatus =
  /** Not checked yet. */
  | "unknown"
  /** This browser has no built-in model, or the device cannot run it. */
  | "unsupported"
  /** The browser can fetch the model, after a click or key press. */
  | "downloadable"
  /** The model is on the machine, and not loaded yet. */
  | "available"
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

/** Resolves once the model is downloaded and loaded. */
let loaded: Promise<void> | undefined;

const getFactory = () =>
  (globalThis as { LanguageModel?: LanguageModelFactory }).LanguageModel;

const setState = (state: Partial<LocalModelState>) =>
  getStore().set(localModelAtom, (previous) => ({ ...previous, ...state }));

/**
 * Gets the browser's model ready, downloading it first if needed. Resolves
 * to whether it is ready, and never throws.
 *
 * NOTE: the browser only starts a download while a click or key press is
 * being handled, so call this from the event handler before awaiting
 * anything else.
 */
export async function prepareLocalModel(): Promise<boolean> {
  const factory = getFactory();
  if (!factory) {
    setState({ status: "unsupported" });
    return false;
  }
  if (!loaded) {
    try {
      const availability = await factory.availability(MODEL_OPTIONS);
      if (availability === "unavailable") {
        setState({ status: "unsupported" });
        return false;
      }
      const needsDownload = availability !== "available";
      if (needsDownload && !navigator.userActivation?.isActive) {
        setState({ status: "downloadable" });
        return false;
      }
      // Two callers can both get here. The second one's session is redundant
      // but harmless, and both wait on a real load.
      setState(
        needsDownload
          ? { status: "downloading", progress: 0, error: undefined }
          : { status: "starting", error: undefined },
      );
      loaded = factory
        .create({
          ...MODEL_OPTIONS,
          monitor: (monitor) =>
            monitor.addEventListener("downloadprogress", (event) => {
              // A model already on the machine reports progress too. Only a
              // real download is shown as one.
              if (getStore().get(localModelAtom).status === "downloading") {
                setState({ progress: event.loaded });
              }
            }),
        })
        // This session only existed to download and load the model. Each
        // prompt gets its own, with its own system prompt.
        .then((session) => session.destroy());
    } catch (e) {
      return fail(e);
    }
  }
  try {
    await loaded;
    setState({ status: "ready", progress: 1 });
    return true;
  } catch (e) {
    return fail(e);
  }
}

function fail(e: unknown) {
  loaded = undefined;
  setState({
    status: "failed",
    error: e instanceof Error ? `${e.name}: ${e.message}` : String(e),
  });
  return false;
}

/**
 * Answers one prompt with the browser's model. Each call starts from a fresh
 * session, so nothing carries over between prompts. `responseConstraint` is a
 * JSON schema the answer must match.
 */
export async function promptLocalModel({
  system,
  prompt,
  responseConstraint,
  signal,
}: {
  system: string;
  prompt: string;
  responseConstraint?: object;
  signal?: AbortSignal;
}): Promise<string> {
  const factory = getFactory();
  if (!factory || !(await prepareLocalModel())) {
    throw new Error("The browser's model is not ready.");
  }
  const session = await factory.create({
    ...MODEL_OPTIONS,
    initialPrompts: [{ role: "system", content: system }],
  });
  try {
    return (
      await session.prompt(prompt, { signal, responseConstraint })
    ).trim();
  } finally {
    session.destroy();
  }
}

/**
 * Finds out whether the browser has a model, without loading it. Loading
 * takes memory, so that waits until the user asks the model something.
 */
export async function checkLocalModel(): Promise<void> {
  const factory = getFactory();
  if (!factory) {
    setState({ status: "unsupported" });
    return;
  }
  try {
    const availability = await factory.availability(MODEL_OPTIONS);
    // A prompt may have started loading the model in the meantime.
    if (getStore().get(localModelAtom).status !== "unknown") return;
    setState({
      status:
        availability === "unavailable"
          ? "unsupported"
          : availability === "available"
            ? "available"
            : "downloadable",
    });
  } catch {
    setState({ status: "unsupported" });
  }
}

/** Forgets the loaded model, for tests. */
export function resetLocalModel() {
  loaded = undefined;
  getStore().set(localModelAtom, { status: "unknown", progress: 0 });
}

/** The state of the browser's model, checked on first use. */
export function useLocalModel(): LocalModelState {
  React.useEffect(() => {
    if (getStore().get(localModelAtom).status === "unknown") {
      checkLocalModel();
    }
  }, []);
  return useAtomValue(localModelAtom);
}

/** Whether to offer the model at all: the browser has one, or can fetch it. */
export const isLocalModelOffered = (status: LocalModelStatus) =>
  status !== "unknown" && status !== "unsupported";
