// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

// Renderers that draw on the processor, by the names they report.
const SOFTWARE_RENDERERS =
  /swiftshader|llvmpipe|softpipe|software|basic render/i;

/**
 * Whether the browser draws with a graphics card.
 *
 * Without one, as with graphics acceleration turned off or on some virtual
 * and remote desktops, the browser puts every frame together on the
 * processor. Anything that moves, even something that is never drawn again,
 * then costs processor time on every frame, for as long as it moves.
 *
 * There is no direct way to ask, so this asks for a WebGL context that the
 * browser refuses when it would be slow, and reads which renderer answers.
 * The context is given back right away. A browser with no WebGL at all
 * counts as having no graphics card.
 */
export const hasGraphicsAcceleration = (): boolean => {
  try {
    const gl = document
      .createElement("canvas")
      .getContext("webgl", { failIfMajorPerformanceCaveat: true });
    if (!gl) return false;
    const info = gl.getExtension("WEBGL_debug_renderer_info");
    const renderer = String(
      gl.getParameter(info ? info.UNMASKED_RENDERER_WEBGL : gl.RENDERER),
    );
    gl.getExtension("WEBGL_lose_context")?.loseContext();
    return !SOFTWARE_RENDERERS.test(renderer);
  } catch {
    return false;
  }
};
