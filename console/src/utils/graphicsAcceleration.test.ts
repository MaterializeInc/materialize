// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { hasGraphicsAcceleration } from "./graphicsAcceleration";

// A WebGL context that reports one renderer, with or without the extension
// that names the real one.
const contextReporting = (renderer: string, { unmasked = true } = {}) => {
  const loseContext = vi.fn();
  const context = {
    RENDERER: 0x1f01,
    getExtension: (name: string) => {
      if (name === "WEBGL_debug_renderer_info") {
        return unmasked ? { UNMASKED_RENDERER_WEBGL: 0x9246 } : null;
      }
      return name === "WEBGL_lose_context" ? { loseContext } : null;
    },
    getParameter: (parameter: number) =>
      parameter === (unmasked ? 0x9246 : 0x1f01) ? renderer : "WebKit WebGL",
  };
  return { context, loseContext };
};
const withContext = (context: unknown) =>
  vi
    .spyOn(HTMLCanvasElement.prototype, "getContext")
    .mockReturnValue(context as RenderingContext);

describe("hasGraphicsAcceleration", () => {
  afterEach(() => {
    vi.restoreAllMocks();
  });

  it("is true for a graphics card, and gives the context back", () => {
    const { context, loseContext } = contextReporting(
      "ANGLE (Apple, ANGLE Metal Renderer: Apple M1 Max, Unspecified Version)",
    );
    const getContext = withContext(context);

    expect(hasGraphicsAcceleration()).toBe(true);
    expect(getContext).toHaveBeenCalledWith("webgl", {
      failIfMajorPerformanceCaveat: true,
    });
    expect(loseContext).toHaveBeenCalled();
  });

  it("is false when the browser refuses a context that would be slow", () => {
    withContext(null);

    expect(hasGraphicsAcceleration()).toBe(false);
  });

  it.each([
    "ANGLE (Google, Vulkan 1.3.0 (SwiftShader Device (Subzero) (0x0000C0DE)), SwiftShader driver)",
    "ANGLE (Mesa, Vulkan 1.4.335 (llvmpipe (LLVM 20.1.2 256 bits) (0x00000000)), llvmpipe)",
    "Microsoft Basic Render Driver",
  ])("is false for a renderer that draws on the processor: %s", (renderer) => {
    withContext(contextReporting(renderer).context);

    expect(hasGraphicsAcceleration()).toBe(false);
  });

  it("reads the plain renderer name when the real one is hidden", () => {
    withContext(contextReporting("llvmpipe", { unmasked: false }).context);

    expect(hasGraphicsAcceleration()).toBe(false);
  });

  it("is false when asking fails", () => {
    vi.spyOn(HTMLCanvasElement.prototype, "getContext").mockImplementation(
      () => {
        throw new Error("no canvas");
      },
    );

    expect(hasGraphicsAcceleration()).toBe(false);
  });
});
