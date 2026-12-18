// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { AUTH_COLORS } from "~/theme/authPage";

/**
 * The background of the auth pages: a dark page with a soft light from the
 * top, and under the auth box the horizon of a large globe, lit along its
 * edge and covered in rings of faint dots. It is kept plain on purpose: the
 * auth box is what the page is for.
 *
 * It is one CSS `background-image` value, a few inline SVGs over gradients.
 * An SVG used this way has no size of its own and stretches to the page, so
 * every x position is a percent of the page width plus a pixel offset, and
 * every y position is in pixels from the top or the bottom of the page.
 *
 * It is still. On the sign-in page it moves a little, for a reader who has
 * not asked for less motion: the rings of dots turn, a light runs along the
 * edge, and short glows of colour travel along the rings, see `STORY`. See
 * `authPageBackground`.
 */

const AMBER = "#F2B45C";
const GREEN = "#4FCB94";
const LAVENDER = "#9B84F5";
const PINK = "#F27AAE";

// The colours mean what they mean on materialize.com: amber is a write to the
// upstream database, green is a view Materialize has updated, pink is a read.
// Lavender is Materialize itself.

/**
 * One thing that moves on the page, in a box of its own, only as big as the
 * thing. A browser draws a moving image again on every frame, and moving the
 * whole background would mean drawing the whole page again every frame. So
 * each piece is drawn once, and its animation only changes the `transform`
 * or the `opacity` of its box, which a browser does without drawing anything
 * again.
 *
 * `css` is the declarations for the box: where it is, the image in it, and
 * its animation. `keyframes` is the animation the declarations name.
 *
 * `layer` is what the piece belongs to: the rings of dots, which lie under
 * everything else, or the rest of the globe.
 */
export type AuthMotionLayer = "dots" | "globe";
export type AuthMotionPiece = {
  css: string;
  keyframes?: string;
  layer: AuthMotionLayer;
  // Only moves on a screen with at least this many device pixels to a CSS
  // pixel, and is shown still on others.
  minDensity?: number;
};

const SURFACE = AUTH_COLORS.surface;
const svgBackground = (svg: string) =>
  `url("data:image/svg+xml,${encodeURIComponent(svg)}")`;

// Where the page is drawn from: the line of "or use your work email" on the
// sign-in box. Frontegg centres the logo and the box in the window, which
// puts that line this far under the middle of the window. In a window too
// short for the box, the page scrolls and the box starts at the top, which
// puts the line this far under the top. The top of the globe sits on the
// line, so it keeps its place under the box in a window of any height.
// Measured on the sign-in page.
const DIVIDER_BELOW_MIDDLE_PX = 34;
const DIVIDER_FROM_TOP_WHEN_SHORT_PX = 454;
// Where that line is, as a CSS length from the top of the window. In an SVG
// used as a background, `vh` is a share of the page's height.
const dividerTop = (half: string) =>
  `max(${half} + ${DIVIDER_BELOW_MIDDLE_PX}px, ${DIVIDER_FROM_TOP_WHEN_SHORT_PX}px)`;
const DIVIDER_TOP_CSS = dividerTop("50%");
const DIVIDER_TOP_IN_SVG = dividerTop("50vh");
// A group in an SVG background drawn around that line.
const onDivider = (content: string) =>
  `<g style="transform:translateY(${DIVIDER_TOP_IN_SVG})">${content}</g>`;

// The horizon: the lit edge of a large circle whose centre is below the page.
type GlobeShape = {
  radius: number;
  // How many rings of dots, counted in from the lit edge.
  rings: number;
};
// Everything on the globe is drawn around the top of the circle. A tall
// window shows this much of the globe under that point.
const GLOBE_DEPTH_SHOWN = 1200;
// The top of the globe is hidden behind the box, and what shows is its lit
// edge either side of the box, lower than the top as the edge curves away.
// So the globe is raised by that much: its edge meets the line of "or use
// your work email" right where it goes behind the box, 234px either side of
// the middle. The edge's bright hairline is 1.68px inside the circle.
const AUTH_BOX_HALF_WIDTH_PX = 234;
const globeLift = ({ radius }: GlobeShape) =>
  Math.round(
    radius - Math.sqrt(radius ** 2 - AUTH_BOX_HALF_WIDTH_PX ** 2) + 1.68,
  );
// The lit edge: a soft glow inside the circle, a bright hairline on it, and a
// fainter glow outside it, each this many pixels from the edge.
const horizonEdge = (centre: string, shape: GlobeShape) => {
  const { radius } = shape;
  const at = (fromEdge: number) => `${+(radius + fromEdge).toFixed(2)}px`;
  return `radial-gradient(circle ${radius}px at ${centre} calc(${DIVIDER_TOP_CSS} + ${radius - globeLift(shape)}px), rgba(20, 14, 48, 0) 0, rgba(20, 14, 48, 0) ${at(-36)}, rgba(170, 140, 255, 0.06) ${at(-7.2)}, rgba(214, 198, 255, 0.26) ${at(-1.68)}, rgba(150, 115, 255, 0.06) ${at(0)}, rgba(150, 115, 255, 0.03) ${at(30)}, transparent ${at(120)})`;
};

// What is drawn inside the horizon, so it reads as a globe: a flat fill, a
// band of colour under the lit edge, and rings of dots that follow the curve,
// each ring fainter than the one outside it. The rings run all the way down
// to the bottom of the page.
// The first ring sits this far inside the lit edge, the rest this far apart.
const GLOBE_RING_INSET = 14;
const GLOBE_RING_GAP = 16;
// The radius of a ring, counted in from the lit edge, 0 is the outer one.
const globeRingRadius = (shape: GlobeShape, ring: number) =>
  shape.radius - GLOBE_RING_INSET - ring * GLOBE_RING_GAP;
// How much fainter things get with depth: the rings fade towards the bottom
// of the page, but not to nothing.
const globeDepthFade = (shape: GlobeShape, ring: number) =>
  0.14 + 0.86 * Math.max(0, 1 - ring / shape.rings) ** 1.5;
// How strong a glow along a ring is.
const globeGlowStrength = (shape: GlobeShape, ring: number) =>
  0.4 + 0.5 * globeDepthFade(shape, ring);
// The distance between dots along a ring, and how big a dot is.
const GLOBE_DOT_SPACING = 14;
const GLOBE_DOT_SIZE = 1.6;
const GLOBE_DOT_COLOUR = "#d4d4dc";
// The flat fill of the globe: a little lavender over the page colour. The
// globe's own light is lavender: its fill, its lit edge and the middle of
// the band. The dots are not: they are a plain cool white, so the globe does
// not read as purple all over.
const GLOBE_FILL = "rgba(150, 115, 255, 0.04)";

// How strong the colours of the band are at the edge, how far in from the
// edge the band reaches, and how far it runs past the first and the last
// colour.
const GLOBE_BAND_OPACITY = 0.12;
const GLOBE_BAND_DEPTH = 150;
const GLOBE_BAND_FADE = 200;

// How strong the dots of the outer ring are. They are kept faint, so the
// globe stays in the background.
const GLOBE_DOT_STRENGTH = 0.27;

// Where things go on the globe. Distances across are in pixels from the top
// of the circle (negative is to the left).
type GlobeSide = { full: number; reach: number };
type GlobeLayout = {
  // The circle, and where it is on the page.
  shape: GlobeShape;
  // How far the dots run to each side: at full strength up to `full`, then
  // fading to nothing at `reach`.
  left: GlobeSide;
  right: GlobeSide;
  // The band of colour: each colour, and where along the edge it is
  // strongest. The band runs from one colour to the next and fades out past
  // the first and the last.
  colours: [string, number][];
  // Short glows of colour along a ring, like the ones on the lines: the
  // ring, where the glow starts, how long it is (negative runs to the left),
  // and its colour.
  pulses: [number, number, number, string][];
  // On a page that moves, glows that travel along a ring take the place of
  // those: the ring, where the middle of the glow starts and where it ends,
  // how long the glow is, its colour, and when in the story it travels, see
  // `STORY`.
  flows: {
    ring: number;
    from: number;
    to: number;
    length: number;
    colour: string;
    during: StoryStep;
  }[];
};
// The top of the globe is on the line of "or use your work email" on the
// sign-in box, in a window of any height. Out at the sides it runs off the
// edges of a smaller window.
const GLOBE_LAYOUT: GlobeLayout = {
  shape: { radius: 1900, rings: 24 },
  left: { full: 760, reach: 1060 },
  right: { full: 760, reach: 1060 },
  colours: [
    [GREEN, -560],
    [LAVENDER, 0],
    [PINK, 560],
  ],
  pulses: [
    [4, -250, 60, AMBER],
    [7, 470, -70, GREEN],
  ],
  // The story's three journeys: a write travels in to the box on the left,
  // and the updated view and the agent's read travel out, to the right and
  // to the left.
  flows: [
    {
      ring: 11,
      from: -590,
      to: -250,
      length: 96,
      colour: AMBER,
      during: "write",
    },
    {
      ring: 9,
      from: 250,
      to: 620,
      length: 96,
      colour: GREEN,
      during: "update",
    },
    {
      ring: 13,
      from: -250,
      to: -470,
      length: 96,
      colour: PINK,
      during: "read",
    },
  ],
};

const buildGlobeSvg = (
  centre: string,
  layout: GlobeLayout,
  // A still page draws all of the globe as one image. A page that moves
  // draws only the globe `under` its rings of dots: it draws the rings, which
  // turn, in a piece of their own, see `globeDots`, and the glows along the
  // rings itself, see `globeFlows`.
  draw: "all" | "under" = "all",
) => {
  const { left, right, shape } = layout;
  const centreDown = shape.radius;
  const ringRadius = (ring: number) => globeRingRadius(shape, ring);
  // Every other ring is shifted by half a dot, so the dots do not line up in
  // spokes.
  const ringShift = (ring: number) => (ring % 2 ? 0.5 : 0);
  // A point on a circle around the centre of the globe, by its angle from the
  // top. The origin is the point the globe is drawn around.
  const pointAt = (radius: number, angle: number) => [
    radius * Math.sin(angle),
    centreDown - radius * Math.cos(angle),
  ];
  const point = (radius: number, angle: number) =>
    pointAt(radius, angle)
      .map((n) => n.toFixed(1))
      .join(" ");

  // The glows run along a ring, bright at the leading end.
  let pulseGradients = "";
  let pulses = "";
  let rings = "";
  if (draw === "all") {
    layout.pulses.forEach(([ring, across, length, colour], i) => {
      const radius = ringRadius(ring);
      const from = Math.asin(across / radius);
      const to = from + length / radius;
      const [[x1, y1], [x2, y2]] = [pointAt(radius, from), pointAt(radius, to)];
      pulseGradients += `<linearGradient id="pulse${i}" gradientUnits="userSpaceOnUse" x1="${x1.toFixed(1)}" y1="${y1.toFixed(1)}" x2="${x2.toFixed(1)}" y2="${y2.toFixed(1)}"><stop stop-color="${colour}" stop-opacity="0"/><stop offset=".8" stop-color="${colour}"/><stop offset="1" stop-color="${colour}" stop-opacity="0"/></linearGradient>`;
      pulses += `<path d="M${point(radius, from)}A${radius} ${radius} 0 0 ${length > 0 ? 1 : 0} ${point(radius, to)}" stroke="url(#pulse${i})" opacity="${globeGlowStrength(shape, ring).toFixed(2)}"/>`;
    });

    for (let ring = 0; ring < shape.rings; ring++) {
      const radius = ringRadius(ring);
      const dotAngle = GLOBE_DOT_SPACING / radius;
      const shift = ringShift(ring);
      // Each ring is an arc drawn as dots. Either side of the top it runs a
      // whole number of dots, so a dot's place does not depend on where the
      // arc starts, and it stops at the end of the fade or as deep as a tall
      // window shows the globe, whichever comes first.
      const dotsToOneSide = (side: { reach: number }) => {
        const furthest = Math.min(
          Math.asin(Math.min(1, side.reach / radius)),
          Math.acos(Math.max(-1, (centreDown - GLOBE_DEPTH_SHOWN) / radius)),
        );
        return Math.floor(furthest / dotAngle - shift) + shift;
      };
      rings += `<path d="M${point(radius, -dotsToOneSide(left) * dotAngle)}A${radius} ${radius} 0 0 1 ${point(radius, dotsToOneSide(right) * dotAngle)}" stroke-opacity="${(GLOBE_DOT_STRENGTH * globeDepthFade(shape, ring)).toFixed(2)}"/>`;
    }
  }

  const dotsWidth = left.reach + right.reach;
  const dotsStop = (x: number, opacity: number) =>
    `<stop offset="${((x + left.reach) / dotsWidth).toFixed(3)}" stop-color="${GLOBE_DOT_COLOUR}" stop-opacity="${opacity}"/>`;
  const bandFrom = layout.colours[0][1] - GLOBE_BAND_FADE;
  const bandTo = layout.colours[layout.colours.length - 1][1] + GLOBE_BAND_FADE;
  const bandStop = (x: number, colour: string, opacity: number) =>
    `<stop offset="${((x - bandFrom) / (bandTo - bandFrom)).toFixed(3)}" stop-color="${colour}" stop-opacity="${opacity}"/>`;
  const globe = `<circle cy="${centreDown}" r="${shape.radius}"`;
  // The band is the whole circle filled with the colours side by side, with
  // the page colour laid back over all of it but the part under the edge:
  // solid in the middle, clear at the edge. The fill goes over both.
  const coverStop = (depth: number, opacity: number) =>
    `<stop offset="${(1 - depth / shape.radius).toFixed(4)}" stop-color="${SURFACE}" stop-opacity="${opacity}"/>`;
  return [
    `<svg xmlns="http://www.w3.org/2000/svg"><defs>`,
    // The rings fade out to both sides, in pixels from the top of the circle.
    `<linearGradient id="sides" gradientUnits="userSpaceOnUse" x1="${-left.reach}" x2="${right.reach}" y1="0" y2="0">${dotsStop(-left.reach, 0)}${dotsStop(-left.full, 1)}${dotsStop(right.full, 1)}${dotsStop(right.reach, 0)}</linearGradient>`,
    `<linearGradient id="band" gradientUnits="userSpaceOnUse" x1="${bandFrom}" x2="${bandTo}" y1="0" y2="0">${bandStop(bandFrom, layout.colours[0][0], 0)}${layout.colours.map(([colour, x]) => bandStop(x, colour, GLOBE_BAND_OPACITY)).join("")}${bandStop(bandTo, layout.colours[layout.colours.length - 1][0], 0)}</linearGradient>`,
    `<radialGradient id="cover" gradientUnits="userSpaceOnUse" cx="0" cy="${centreDown}" r="${shape.radius}">${coverStop(GLOBE_BAND_DEPTH, 1)}${coverStop(GLOBE_BAND_DEPTH * 0.55, 0.82)}${coverStop(GLOBE_BAND_DEPTH * 0.25, 0.5)}${coverStop(GLOBE_BAND_DEPTH * 0.08, 0.2)}${coverStop(0, 0)}</radialGradient>`,
    pulseGradients,
    `</defs><svg x="${centre}" overflow="visible">`,
    onDivider(
      [
        `<g transform="translate(0 ${-globeLift(shape)})">`,
        `${globe} fill="url(#band)"/>${globe} fill="url(#cover)"/>${globe} fill="${GLOBE_FILL}"/>`,
        ...(draw === "all"
          ? [
              `<g fill="none" stroke="url(#sides)" stroke-width="${GLOBE_DOT_SIZE}" stroke-linecap="round" stroke-dasharray="0.01 ${GLOBE_DOT_SPACING}">${rings}</g>`,
              `<g fill="none" stroke-width="1" stroke-linecap="round">${pulses}</g>`,
            ]
          : []),
        `</g>`,
      ].join(""),
    ),
    `</svg></svg>`,
  ].join("");
};

/**
 * The rings of dots on a page that moves, where the globe turns: the dots
 * travel slowly along their rings.
 *
 * The rings are one image in a box of their own, turned about the centre of
 * the globe. So that it can turn for ever, the dots here are the same angle
 * apart on every ring, the angle that puts the dots of the outer ring as far
 * apart as on a still page. Turning the box by that angle puts every dot
 * where its neighbour was, so the turn starts again from the start without
 * a jump. The deeper rings are a little denser for it than on a still page.
 */
const GLOBE_TURN = {
  // How long the globe takes to turn by one dot, in seconds.
  seconds: 2.6,
  // The box reaches this far past the dots at each side.
  margin: 30,
  // A dot is under two pixels across. On a screen with one device pixel to
  // a CSS pixel it gets brighter and fainter as it crosses from one pixel to
  // the next, by about a third, and a field of them shimmers. On a denser
  // screen it holds steady. So the globe only turns on a denser screen.
  minDensity: 1.5,
};
const globeDots = (centre: string, layout: GlobeLayout): AuthMotionPiece => {
  const { shape, left, right } = layout;
  const dotAngle = GLOBE_DOT_SPACING / globeRingRadius(shape, 0);
  const width = left.reach + right.reach + 2 * GLOBE_TURN.margin;
  const height = GLOBE_DEPTH_SHOWN + GLOBE_TURN.margin;
  // In the box, the top of the globe is the middle of the top edge.
  const originX = left.reach + GLOBE_TURN.margin;
  const point = (radius: number, angle: number) =>
    `${(originX + radius * Math.sin(angle)).toFixed(1)} ${(shape.radius - radius * Math.cos(angle)).toFixed(1)}`;
  let rings = "";
  for (let ring = 0; ring < shape.rings; ring++) {
    const radius = globeRingRadius(shape, ring);
    // Every other ring is shifted by half a dot, as on a still page.
    const shift = ring % 2 ? 0.5 : 0;
    // Each ring runs to the end of the fade or as deep as a tall window
    // shows the globe, and a dot further, for the dot the turn brings in.
    const dotsTo = (side: GlobeSide) =>
      Math.floor(
        Math.min(
          Math.asin(Math.min(1, side.reach / radius)),
          Math.acos(Math.max(-1, (shape.radius - GLOBE_DEPTH_SHOWN) / radius)),
        ) /
          dotAngle -
          shift,
      ) +
      shift +
      1;
    rings += `<path d="M${point(radius, -dotsTo(left) * dotAngle)}A${radius} ${radius} 0 0 1 ${point(radius, dotsTo(right) * dotAngle)}" stroke-dasharray="0.01 ${(dotAngle * radius - 0.01).toFixed(4)}" stroke-opacity="${(GLOBE_DOT_STRENGTH * globeDepthFade(shape, ring)).toFixed(2)}"/>`;
  }
  const stop = (x: number, opacity: number) =>
    `<stop offset="${((x + left.reach) / (left.reach + right.reach)).toFixed(3)}" stop-color="${GLOBE_DOT_COLOUR}" stop-opacity="${opacity}"/>`;
  const svg = [
    `<svg xmlns="http://www.w3.org/2000/svg" width="${width}" height="${height}">`,
    // The rings fade out to both sides, as on a still page.
    `<defs><linearGradient id="sides" gradientUnits="userSpaceOnUse" x1="${GLOBE_TURN.margin}" x2="${width - GLOBE_TURN.margin}" y1="0" y2="0">${stop(-left.reach, 0)}${stop(-left.full, 1)}${stop(right.full, 1)}${stop(right.reach, 0)}</linearGradient></defs>`,
    `<g fill="none" stroke="url(#sides)" stroke-width="${GLOBE_DOT_SIZE}" stroke-linecap="round">${rings}</g>`,
    `</svg>`,
  ].join("");
  return {
    css: [
      `left:calc(${centre} - ${originX}px)`,
      `top:calc(${DIVIDER_TOP_CSS} - ${globeLift(shape)}px)`,
      `width:${width}px`,
      `height:${height}px`,
      `background-image:${svgBackground(svg)}`,
      `transform-origin:${originX}px ${shape.radius}px`,
      `animation:mz-auth-turn ${GLOBE_TURN.seconds}s linear infinite`,
    ].join(";"),
    keyframes: `@keyframes mz-auth-turn{to{transform:rotate(${((dotAngle * 180) / Math.PI).toFixed(4)}deg)}}`,
    layer: "dots",
    minDensity: GLOBE_TURN.minDensity,
  };
};

/**
 * The story the sign-in page tells, again and again, in glows of colour along
 * the rings of the globe, after the walkthrough on materialize.com:
 *
 * 1. `write`: a write, amber, travels along a ring to the box.
 * 2. `land`: it arrives, and the lit edge of the globe brightens and fades.
 * 3. `update`: the updated view, green, travels out along a ring.
 * 4. `read`: an agent's read, pink, travels out along another.
 *
 * Every piece of the story runs one animation of the same length, started at
 * the same moment, so they keep in step for as long as the page is open.
 * Each step is when it starts and ends, as shares of that length.
 */
const STORY = {
  seconds: 12,
  // The story starts once the page has arrived, see `AuthBackdropLayers`.
  startsAfter: 1,
  // The page tells the story this many times and then comes to rest, see
  // `authPageBackground`.
  rounds: 3,
  steps: {
    write: [0, 0.24],
    land: [0.2, 0.46],
    update: [0.26, 0.46],
    read: [0.6, 0.78],
  },
};
type StoryStep = keyof typeof STORY.steps;
// A share of the story as a keyframe.
const storyAt = (share: number) => `${+(share * 100).toFixed(2)}%`;
// A moment part of the way through a step.
const within = (step: StoryStep, share: number) => {
  const [from, to] = STORY.steps[step];
  return from + (to - from) * share;
};
/**
 * The animation of one piece of the story. `frames` is what the piece looks
 * like at moments of the story, as CSS declarations: before the first moment
 * it looks as it does at the first, after the last as it does at the last.
 * `timing` is how it gets from one moment to the next.
 */
const storyAnimation = (
  name: string,
  frames: [number, string][],
  timing = "ease-in-out",
) => {
  const [first, last] = [frames[0], frames[frames.length - 1]];
  const all: [number, string][] = [
    ...(first[0] > 0 ? [[0, first[1]] as [number, string]] : []),
    ...frames,
    ...(last[0] < 1 ? [[1, last[1]] as [number, string]] : []),
  ];
  return {
    css: `animation:mz-auth-${name} ${STORY.seconds}s ${timing} ${STORY.startsAfter}s infinite backwards`,
    keyframes: `@keyframes mz-auth-${name}{${all.map(([at, look]) => `${storyAt(at)}{${look}}`).join("")}}`,
  };
};

/**
 * A short arc that travels along a circle around the centre of the globe: a
 * glow along a ring, or the light on the edge.
 *
 * The arc is drawn once, at the top of its circle, in a box just big enough
 * for it. The box is then turned about the centre of the globe, far below it,
 * which carries the arc along the circle without drawing it again.
 */
const globeTraveller = ({
  centre,
  shape,
  radius,
  length,
  margin,
  from,
  to,
  stops,
  strokes,
  animation,
}: {
  centre: string;
  shape: GlobeShape;
  // The radius of the circle the arc is on, and how long the arc is.
  radius: number;
  length: number;
  // The room around the arc in its box, for a glow wider than a line.
  margin: number;
  // Where the middle of the arc starts and ends, in pixels across from the
  // top of the circle.
  from: number;
  to: number;
  // The colour along the arc, as gradient stops from its trailing end to its
  // leading end, and the strokes the arc is drawn with, as SVG attributes.
  stops: string;
  strokes: string[];
  // The animation that turns the box from one angle to the other.
  animation: (from: string, to: string) => { css: string; keyframes: string };
}): AuthMotionPiece => {
  const half = length / 2 / radius;
  const width = 2 * Math.ceil(radius * Math.sin(half) + margin);
  const height = Math.ceil(radius * (1 - Math.cos(half)) + 2 * margin);
  // In the box, the centre of the circle is under the middle of the box.
  const end = (side: -1 | 1) =>
    `${(width / 2 + side * radius * Math.sin(half)).toFixed(2)} ${(margin + radius * (1 - Math.cos(half))).toFixed(2)}`;
  // The leading end is the one it travels towards.
  const [tail, head] = to > from ? [end(-1), end(1)] : [end(1), end(-1)];
  const [x1, y1, x2, y2] = [...tail.split(" "), ...head.split(" ")];
  const svg = [
    `<svg xmlns="http://www.w3.org/2000/svg" width="${width}" height="${height}">`,
    `<defs><linearGradient id="along" gradientUnits="userSpaceOnUse" x1="${x1}" y1="${y1}" x2="${x2}" y2="${y2}">${stops}</linearGradient></defs>`,
    ...strokes.map(
      (stroke) =>
        `<path fill="none" stroke="url(#along)" stroke-linecap="round" d="M${end(-1)}A${radius} ${radius} 0 0 1 ${end(1)}" ${stroke}/>`,
    ),
    `</svg>`,
  ].join("");
  const turned = (across: number) =>
    `rotate(${((Math.asin(across / radius) * 180) / Math.PI).toFixed(2)}deg)`;
  const { css, keyframes } = animation(turned(from), turned(to));
  // The top of the arc's circle is this far under the line the globe is
  // drawn from.
  const top = shape.radius - radius - globeLift(shape) - margin;
  return {
    css: [
      `left:calc(${centre} - ${width / 2}px)`,
      `top:calc(${DIVIDER_TOP_CSS} + ${+top.toFixed(2)}px)`,
      `width:${width}px`,
      `height:${height}px`,
      `background-image:${svgBackground(svg)}`,
      `transform-origin:${width / 2}px ${+(margin + radius).toFixed(2)}px`,
      `opacity:0`,
      css,
    ].join(";"),
    keyframes,
    layer: "globe",
  };
};

// A glow fades in over the first part of its journey and out over the last,
// each this share of the journey.
const FLOW_FADE = 0.15;
/**
 * The glows that travel along the rings of a page that moves, in place of the
 * still ones: bright at the leading end, like the glows on the lines of
 * materialize.com. Each makes its journey during one step of the story.
 */
const globeFlows = (centre: string, layout: GlobeLayout): AuthMotionPiece[] =>
  layout.flows.map(({ ring, colour, during, ...flow }) =>
    globeTraveller({
      ...flow,
      centre,
      shape: layout.shape,
      radius: globeRingRadius(layout.shape, ring),
      margin: 4,
      stops: `<stop stop-color="${colour}" stop-opacity="0"/><stop offset=".8" stop-color="${colour}"/><stop offset="1" stop-color="${colour}" stop-opacity="0"/>`,
      // A soft glow, and the line in it.
      strokes: [
        `stroke-width="6" opacity="${(0.2 * globeGlowStrength(layout.shape, ring)).toFixed(2)}"`,
        `stroke-width="1.5" opacity="${globeGlowStrength(layout.shape, ring).toFixed(2)}"`,
      ],
      // It moves at an even speed.
      animation: (from, to) =>
        storyAnimation(
          during,
          [
            [within(during, 0), `opacity:0;transform:${from}`],
            [within(during, FLOW_FADE), `opacity:1`],
            [within(during, 1 - FLOW_FADE), `opacity:1`],
            [within(during, 1), `opacity:0;transform:${to}`],
          ],
          "linear",
        ),
    }),
  );

// The light on the edge of the globe: a stretch of the lit edge's hairline
// that is brighter than the rest, with a soft glow around it. It crosses the
// page from left to right, as far as the edge shows in a wide window, and
// then rests. It keeps its own time, apart from the story: for this share of
// a round it travels, fading in and out over this share at each end.
const EDGE_LIGHT = {
  colour: "#ebe4ff",
  length: 560,
  reach: 1150,
  seconds: 14,
  startsAt: 0.15,
  travels: 0.7,
  fades: 0.1,
};
const globeEdgeLight = (centre: string, shape: GlobeShape): AuthMotionPiece =>
  globeTraveller({
    centre,
    shape,
    // The hairline is this far inside the circle, see `horizonEdge`.
    radius: shape.radius - 1.68,
    length: EDGE_LIGHT.length,
    margin: 8,
    from: -EDGE_LIGHT.reach,
    to: EDGE_LIGHT.reach,
    stops: `<stop stop-color="${EDGE_LIGHT.colour}" stop-opacity="0"/><stop offset=".5" stop-color="${EDGE_LIGHT.colour}"/><stop offset="1" stop-color="${EDGE_LIGHT.colour}" stop-opacity="0"/>`,
    // The glow, and the hairline in it.
    strokes: [
      `stroke-width="14" opacity=".12"`,
      `stroke-width="1.6" opacity=".9"`,
    ],
    animation: (from, to) => ({
      css: `animation:mz-auth-light ${EDGE_LIGHT.seconds}s linear ${(-EDGE_LIGHT.startsAt * EDGE_LIGHT.seconds).toFixed(2)}s infinite`,
      keyframes: `@keyframes mz-auth-light{0%{opacity:0;transform:${from}}${storyAt(EDGE_LIGHT.fades)},${storyAt(EDGE_LIGHT.travels - EDGE_LIGHT.fades)}{opacity:1}${storyAt(EDGE_LIGHT.travels)},100%{opacity:0;transform:${to}}}`,
    }),
  });

// When the write lands, the lit edge of the globe brightens and fades: a
// second, brighter copy of the edge is laid over it in a band of its own,
// and comes and goes. The band starts this far above the top of the globe,
// for the glow outside the edge, and is tall enough for the edge as it
// curves down to the sides of a wide window. `strength` is how much of the
// brighter copy shows at the brightest moment.
const EDGE_PULSE = { above: 130, height: 660, strength: 0.75 };
const globeEdgePulse = (centre: string, shape: GlobeShape): AuthMotionPiece => {
  const { radius } = shape;
  const at = (fromEdge: number) => `${+(radius + fromEdge).toFixed(2)}px`;
  const top = `calc(${DIVIDER_TOP_CSS} - ${globeLift(shape) + EDGE_PULSE.above}px)`;
  // It brightens quickly and takes the rest of the step to fade.
  const { css, keyframes } = storyAnimation("land", [
    [within("land", 0), `opacity:0`],
    [within("land", 0.25), `opacity:${EDGE_PULSE.strength}`],
    [within("land", 1), `opacity:0`],
  ]);
  return {
    css: [
      `left:0`,
      `right:0`,
      `top:${top}`,
      `height:${EDGE_PULSE.height}px`,
      `background-image:radial-gradient(circle ${radius}px at ${centre} ${radius + EDGE_PULSE.above}px, rgba(170, 140, 255, 0) ${at(-70)}, rgba(170, 140, 255, 0.07) ${at(-12)}, rgba(226, 214, 255, 0.4) ${at(-1.68)}, rgba(150, 115, 255, 0.14) ${at(0)}, rgba(150, 115, 255, 0.05) ${at(36)}, transparent ${at(120)})`,
      `opacity:0`,
      css,
    ].join(";"),
    keyframes,
    layer: "globe",
  };
};

// The top of the page, over the box: a soft light from above, so the top is
// not flat black. It is the cool white of the globe's dots with a little
// lavender in it, and faint: the page stays dark.
const FORM_TOP_LIGHT = `radial-gradient(ellipse 860px 480px at 50% -140px, rgba(190, 176, 255, 0.13), rgba(190, 176, 255, 0.05) 55%, transparent 78%)`;

// The page: the horizon under the box. `still` is the whole page as one
// background. A page that moves is drawn in layers: `under` is the page
// without anything that moves, and `pieces` is those things, each on its own.
const centredPage = (layout: GlobeLayout) => {
  const page = (globe: string) =>
    [
      globe,
      horizonEdge("50%", layout.shape),
      FORM_TOP_LIGHT,
      `linear-gradient(${SURFACE}, ${SURFACE})`,
    ].join(", ");
  return {
    still: page(svgBackground(buildGlobeSvg("50%", layout, "all"))),
    under: page(svgBackground(buildGlobeSvg("50%", layout, "under"))),
    // The story ends with everything in it back as it was, so this is a
    // moment when nothing on the page is out of its place.
    settlesAfter: STORY.startsAfter + STORY.rounds * STORY.seconds,
    pieces: [
      globeDots("50%", layout),
      globeEdgePulse("50%", layout.shape),
      globeEdgeLight("50%", layout.shape),
      ...globeFlows("50%", layout),
    ],
  };
};

/**
 * The background of every auth page, built once. `still` is the whole page as
 * one background, for every page but sign-in and for a reader who has asked
 * for less motion. On sign-in the page moves: it is drawn from `under`, then
 * the rings of dots, then the other `pieces`. It moves for `settlesAfter`
 * seconds, long enough to tell its story a few times, and then gives way to
 * the still page: something that moves costs the reader's computer a little
 * on every frame, for as long as it moves. See `AuthBackdropLayers`.
 *
 * This module is only loaded on the auth pages, see `AuthPageBackdrop`.
 */
export const authPageBackground = centredPage(GLOBE_LAYOUT);
