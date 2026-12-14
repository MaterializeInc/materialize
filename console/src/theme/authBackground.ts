// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import codeFont from "~/font/dm-mono/DMMono-Regular.ascii.woff2?inline";
import { AUTH_COLORS } from "~/theme/authPage";

/**
 * The background of the auth pages: a dark page with a soft light from the
 * top, faint tiles and maths symbols either side of the auth box, and the
 * horizon of a large globe under it, with SQL and small panels lying on the
 * globe that tell the story of the walkthrough on materialize.com.
 *
 * It is one CSS `background-image` value, a few inline SVGs over gradients.
 * An SVG used this way has no size of its own and stretches to the page, so
 * every x position is a percent of the page width plus a pixel offset, and
 * every y position is in pixels from the top or the bottom of the page.
 *
 * It is still. On the sign-in page one thing in it moves, the mark beside
 * LIVE on the view, for a reader who has not asked for less motion, see
 * `authPageBackground`.
 */

/**
 * Below this window width the panels and the SQL on the globe under the auth
 * box are not drawn: there is no room for them beside the box.
 */
const AUTH_WIDE_MIN_WIDTH_PX = 1001;

const AMBER = "#F2B45C";
const GREEN = "#4FCB94";
const LAVENDER = "#9B84F5";
const PINK = "#F27AAE";

// The colours mean what they mean on materialize.com: amber is a write to the
// upstream database, green is a view Materialize has updated, pink is a read.
// Lavender is Materialize itself.

// Labels and code are in the mono face of the auth pages. An SVG used as a
// background cannot load the page's fonts, so each SVG carries its own copy:
// a cut of the font with only the letters, digits and punctuation of ASCII,
// inlined by the bundler as a data URI.
const CODE_FONT_FACE = `@font-face{font-family:auth-code;src:url(${codeFont}) format("woff2")}`;
const CODE_FONT = `font-family="auth-code, ui-monospace, SFMono-Regular, Menlo, Consolas, monospace"`;
// How wide one letter of that face is, as a share of the font size.
const CODE_FONT_ADVANCE = 0.6;

// Line icons on a 24px grid.
const ICONS = {
  database: `<ellipse cx="12" cy="6" rx="7" ry="3"/><path d="M5 6v12c0 1.66 3.13 3 7 3s7-1.34 7-3V6"/><path d="M5 12c0 1.66 3.13 3 7 3s7-1.34 7-3"/>`,
  table: `<rect x="4" y="5" width="16" height="14" rx="2"/><path d="M4 10h16M4 14.5h16M10 10v9"/>`,
  activity: `<path d="M3 12h4l3-7 4 14 3-7h4"/>`,
  bars: `<path d="M5 20v-8M12 20V5M19 20v-5"/>`,
  layers: `<path d="M12 4l9 4.5-9 4.5-9-4.5L12 4z"/><path d="M3 13l9 4.5 9-4.5"/>`,
  filter: `<path d="M4 5.5h16l-6.2 7.2V19l-3.6-1.8v-4.5L4 5.5z"/>`,
  code: `<path d="M8 8l-4 4 4 4M16 8l4 4-4 4M13.5 6l-3 12"/>`,
  cloud: `<path d="M7 18.5a4 4 0 0 1-.6-7.95 5.5 5.5 0 0 1 10.7-1.1A4.5 4.5 0 0 1 17 18.5H7z"/>`,
  terminal: `<rect x="3.5" y="5" width="17" height="14" rx="2.5"/><path d="M7.5 10l3 2.5-3 2.5M13 15h3.5"/>`,
  stream: `<path d="M3 8.5c3-2.5 6 2.5 9 0s6 2.5 9 0M3 15.5c3-2.5 6 2.5 9 0s6 2.5 9 0"/>`,
  agent: `<rect x="4.5" y="7.5" width="15" height="12" rx="3.5"/><path d="M12 4.5v3M9.5 13h.01M14.5 13h.01"/>`,
};
type Icon = keyof typeof ICONS;

/**
 * One thing that moves on the page, in a box of its own: a band across the
 * page, only as tall as the thing. A browser draws a moving image again on
 * every frame, and moving the whole background would mean drawing the whole
 * page again every frame.
 *
 * `css` is the declarations for the band. It is as wide as the page and sits
 * at whole pixels, so its image places things exactly as the background
 * does. `keyframes` is any animation the declarations name.
 */
export type AuthMotionPiece = {
  css: string;
  keyframes?: string;
  // Only shown in a window at least this tall, and at least this wide.
  minHeight?: number;
  minWidth?: number;
};

// The tiles either side of the box, see `formField`.
// The share of a tile's width that its icon takes.
const TILE_ICON_SHARE = 0.46;
const ICON_STROKE = 1.35;
// The tiles and the symbols either side of the box need this much room, or
// they would crowd it.
const AUTH_FIELD_MIN_WIDTH_PX = 1240;

// A band reaches this far above and below what moves in it.
const MOTION_BAND_MARGIN = 4;
/** An icon centred on the current point. `size` is its width in pixels. */
const iconMarkup = (
  name: Icon,
  size: number,
  opacity: number,
  strokeWidth: number,
) => {
  const scale = size / 24;
  return `<g transform="translate(${-12 * scale} ${-12 * scale}) scale(${scale})" fill="none" stroke="#fff" stroke-opacity="${opacity}" stroke-width="${strokeWidth / scale}" stroke-linecap="round" stroke-linejoin="round">${ICONS[name]}</g>`;
};

const SURFACE = AUTH_COLORS.surface;
const svgBackground = (svg: string) =>
  `url("data:image/svg+xml,${encodeURIComponent(svg)}")`;

// Where the page is drawn from: the line of "or use your work email" on the
// sign-in box. Frontegg centres the logo and the box in the window, which
// puts that line this far under the middle of the window. In a window too
// short for the box, the page scrolls and the box starts at the top, which
// puts the line this far under the top. The top of the globe sits on the
// line, and the tiles either side of the box are placed around it, so they
// keep their places beside the box in a window of any height. Measured on
// the sign-in page.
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

// What is drawn inside the horizon, so it reads as a globe with data on it: a
// flat fill, a band of colour under the lit edge, rings of dots that follow
// the curve, each ring fainter than the one outside it, small shapes and
// maths symbols in place of a few of the dots, SQL written along the rings,
// and small panels lying on it. The rings run all the way down to the bottom
// of the page, and a panel low on the globe runs off it. It is kept quiet on
// purpose: few marks, faint dots, three panels to a page.
//
// The SQL and the panels tell the story of the walkthrough on materialize.com,
// with its names and numbers: a view counts each customer's open orders, the
// customer_context view updates for customer 4417, and an agent reads it.
// The first ring sits this far inside the lit edge, the rest this far apart.
const GLOBE_RING_INSET = 14;
const GLOBE_RING_GAP = 16;
// The distance between dots along a ring.
const GLOBE_DOT_SPACING = 14;
const GLOBE_DOT_COLOUR = "#d4d4dc";
// The flat fill of the globe: a little lavender over the page colour. The
// globe's own light is lavender: its fill, its lit edge and the middle of
// the band. What is drawn on it is not: the dots and the code are a plain
// cool white, so the globe does not read as purple all over.
const GLOBE_FILL = "rgba(150, 115, 255, 0.04)";

// How strong the colours of the band are at the edge, how far in from the
// edge the band reaches, and how far it runs past the first and the last
// colour.
const GLOBE_BAND_OPACITY = 0.12;
const GLOBE_BAND_DEPTH = 150;
const GLOBE_BAND_FADE = 200;

// The marks that take the place of some dots, each drawn around its own
// centre: a few plain shapes, filled, about 5px across, and more maths
// symbols, drawn as lines 6px across and then scaled up.
const GLOBE_SHAPES = {
  square: `<rect x="-2.1" y="-2.1" width="4.2" height="4.2" rx=".7"/>`,
  triangle: `<path d="M0 -3 2.8 2H-2.8Z"/>`,
  diamond: `<path d="M0 -3 3 0 0 3-3 0Z"/>`,
};
const GLOBE_SYMBOLS = {
  plus: `<path d="M-3 0H3M0 -3V3"/>`,
  times: `<path d="M-2.4 -2.4 2.4 2.4M2.4 -2.4-2.4 2.4"/>`,
  equals: `<path d="M-3 -1.4H3M-3 1.4H3"/>`,
  sigma: `<path d="M2.4 -3H-2.4L.4 0-2.4 3H2.4"/>`,
  star: `<path d="M0 -3V3M-2.6 -1.5 2.6 1.5M2.6 -1.5-2.6 1.5"/>`,
  pi: `<path d="M-3 -1.9H3M-1.3 -1.9V3M1.4 -1.9V2Q1.4 3 2.7 2.8"/>`,
  omega: `<path d="M-3 3H-1.1V2.1A2.9 2.9 0 1 1 1.1 2.1V3H3"/>`,
  infinity: `<path d="M0 0C-.9 -1.5-3.1 -1.6-3.1 0S-.9 1.5 0 0 3.1 -1.6 3.1 0 .9 1.5 0 0"/>`,
  partial: `<path d="M1.7 1.1V-.2C1.7 -2.4.6 -3.2-.6 -3.2-1.3 -3.2-1.8 -2.9-2 -2.5M1.7 1.1A1.8 1.8 0 1 1-1.9 1.1 1.8 1.8 0 1 1 1.7 1.1"/>`,
  nabla: `<path d="M-3 -2.6H3L0 2.8Z"/>`,
  root: `<path d="M-3.2 .4H-2.1L-.7 2.9 1.2 -2.9H3.2"/>`,
  phi: `<path d="M0 -3.4V3.4M2.5 0A2.5 2 0 1 1-2.5 0 2.5 2 0 1 1 2.5 0"/>`,
  lambda: `<path d="M-2.6 3 0 -.6M-1.8 -3.2Q-.6 -3.6 0 -2.2L2.6 3"/>`,
  integral: `<path d="M1.8 -2.8Q1.3 -3.5.6 -3.1 0 -2.7 0 -1.5V1.5Q0 2.7-.6 3.1-1.3 3.5-1.8 2.8"/>`,
};
type GlobeMark = keyof typeof GLOBE_SHAPES | keyof typeof GLOBE_SYMBOLS;
const GLOBE_MARKS = [
  ...Object.keys(GLOBE_SHAPES),
  ...Object.keys(GLOBE_SYMBOLS),
] as GlobeMark[];
// A mark drawn around the current point, `scale` times its size: a shape
// filled, a symbol drawn as lines of the same width at any scale.
const globeMark = (mark: GlobeMark, scale: number) =>
  mark in GLOBE_SHAPES
    ? `<g fill="currentColor">${GLOBE_SHAPES[mark as keyof typeof GLOBE_SHAPES]}</g>`
    : `<g transform="scale(${scale})" fill="none" stroke="currentColor" stroke-width="${(GLOBE_SYMBOL_STROKE / scale).toFixed(2)}" stroke-linecap="round" stroke-linejoin="round">${GLOBE_SYMBOLS[mark as keyof typeof GLOBE_SYMBOLS]}</g>`;
// About one dot in this many becomes a mark, but never within this many
// pixels of another mark, so the marks are spread out without lining up. Of
// the marks, this share takes one of the colours instead of the colour of the
// dots.
const GLOBE_SYMBOL_SCALE = 1.25;
const GLOBE_SYMBOL_STROKE = 1.2;
const GLOBE_DOTS_PER_MARK = 7;
const GLOBE_MARK_GAP = 62;
const GLOBE_COLOURED_SHARE = 0.4;
// This share of the marks is drawn fainter than the rest.
const GLOBE_FAINT_SHARE = 0.45;
// How strong the marks are at most, coloured and plain, and how strong the
// dots of the outer ring are. All are kept faint, so the globe stays in the
// background.
const GLOBE_MARK_STRENGTH = { coloured: 0.6, plain: 0.36 };
const GLOBE_DOT_STRENGTH = 0.27;

// The colours of the code on the globe, by what a word is.
const SYNTAX = {
  keyword: "#e6e6ec",
  function: PINK,
  string: GREEN,
  number: AMBER,
  name: "#a9a9b4",
  punctuation: "#84848f",
};
const SQL_KEYWORDS = new Set(
  "CREATE VIEW AS FROM WHERE GROUP BY INDEX ON SELECT SUBSCRIBE TO".split(" "),
);
const escapeXml = (text: string) =>
  text.replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;");
const coloured = (colour: string, text: string) =>
  `<tspan fill="${colour}">${escapeXml(text)}</tspan>`;
// One line of SQL as coloured SVG text.
const sqlMarkup = (sql: string) => {
  const words = sql.match(/'[^']*'|[A-Za-z_]\w*|\d+|\s+|./g) ?? [];
  return words
    .map((word, i) => {
      if (/^\s/.test(word)) return " ";
      if (word.startsWith("'")) return coloured(SYNTAX.string, word);
      if (/^\d/.test(word)) return coloured(SYNTAX.number, word);
      if (SQL_KEYWORDS.has(word)) return coloured(SYNTAX.keyword, word);
      if (!/^\w/.test(word)) return coloured(SYNTAX.punctuation, word);
      return coloured(
        words[i + 1] === "(" ? SYNTAX.function : SYNTAX.name,
        word,
      );
    })
    .join("");
};
// The SQL along the rings: its size, and about how wide one letter is with
// its spacing, to keep the marks clear of it.
const GLOBE_SQL_SIZE = 10.5;
const GLOBE_SQL_SPACING = 0.3;
const GLOBE_SQL_ADVANCE =
  GLOBE_SQL_SIZE * CODE_FONT_ADVANCE + GLOBE_SQL_SPACING;

// The panels, each drawn around its own centre, with its size.
const PANEL_TEXT = `${CODE_FONT} font-size="7" letter-spacing=".2"`;
// One row of the view: whether the row was removed or added, then the id, the
// balance and the open orders. A removed row is dim and struck through.
const viewRow = (
  y: number,
  diff: "" | "-1" | "+1",
  values: [string, string, string],
) => {
  const colour = diff === "-1" ? AMBER : GREEN;
  const cells = [
    `<text x="-46" y="${y + 2.5}" ${PANEL_TEXT}>${values[0]}</text>`,
    `<text x="38" y="${y + 2.5}" ${PANEL_TEXT} text-anchor="end">${values[1]}</text>`,
    `<text x="64" y="${y + 2.5}" ${PANEL_TEXT} text-anchor="end">${values[2]}</text>`,
  ].join("");
  return [
    diff
      ? `<rect x="-75" y="${y - 6}" width="2" height="12" fill="${colour}"/><text x="-66" y="${y + 2.5}" ${PANEL_TEXT} fill="${colour}">${diff}</text>`
      : "",
    `<g fill="${SYNTAX.name}" opacity="${diff === "+1" ? 1 : 0.55}">${cells}</g>`,
    diff === "-1"
      ? `<path d="M-46 ${y}H64" stroke="${SYNTAX.name}" stroke-opacity=".55" stroke-width=".7"/>`
      : "",
  ].join("");
};
// The mark beside the word LIVE on the view: where it is from the centre of
// the panel, and how big.
const VIEW_LIVE_DOT = { across: 46, down: -21.5, radius: 1.6 };
// A panel's LIVE mark: where it is from the centre of the panel, and how big.
type LiveMark = { across: number; down: number; radius: number };
const liveMarkup = ({ across, down, radius }: LiveMark) =>
  `<circle cx="${across}" cy="${down}" r="${radius}" fill="${GREEN}"/>`;
// Where that mark moves it breathes: how long one breath takes, and how much
// of its strength is left at the faintest point.
const LIVE_DOT_SECONDS = 2.8;
const LIVE_DOT_LOW = 0.3;
// The panels on the globe. They use the names and numbers of the walkthrough
// on materialize.com: a view counts each customer's open orders, the
// customer_context view updates the row for customer 4417, and an agent
// reads it.
const GLOBE_PANELS = {
  // A terminal: the agent's read of the view for one customer, and the row
  // that comes back, with the values that just changed in pink.
  terminal: {
    width: 176,
    height: 70,
    content: [
      [0, 6, 12]
        .map(
          (x) =>
            `<circle cx="${-78 + x}" cy="-26" r="1.5" fill="#fff" fill-opacity=".22"/>`,
        )
        .join(""),
      `<path d="M-88 -18H88" stroke="#fff" stroke-opacity=".08"/>`,
      `<text x="-78" y="-6" ${PANEL_TEXT}>${coloured(SYNTAX.punctuation, "=>")} ${sqlMarkup("SELECT * FROM customer_context")}</text>`,
      `<text x="-64.5" y="5" ${PANEL_TEXT}>${sqlMarkup("WHERE id = 4417;")}</text>`,
      `<rect x="-88" y="12" width="176" height="14" fill="#fff" fill-opacity=".03"/>`,
      `<rect x="-88" y="12" width="2" height="14" fill="${PINK}"/>`,
      `<text x="-78" y="21.5" ${PANEL_TEXT} fill="${SYNTAX.name}">4417</text>`,
      `<text x="-52" y="21.5" ${PANEL_TEXT} fill="${SYNTAX.name}">Rhea Patel</text>`,
      `<text x="44" y="21.5" ${PANEL_TEXT} fill="${PINK}" text-anchor="end">1280.00</text>`,
      `<text x="62" y="21.5" ${PANEL_TEXT} fill="${PINK}" text-anchor="end">2</text>`,
      `<text x="78" y="21.5" ${PANEL_TEXT} fill="${SYNTAX.name}" text-anchor="end">1</text>`,
    ].join(""),
  },
  // The view: its name, a live mark, and three rows. The last two are one
  // update: the old row for customer 4417 removed, the new one added.
  view: {
    width: 150,
    height: 64,
    content: [
      `<circle cx="-64" cy="-21.5" r="2" fill="${LAVENDER}"/>`,
      `<text x="-57" y="-19" ${PANEL_TEXT} fill="${SYNTAX.name}">customer_context</text>`,
      `<text x="51" y="-19.3" ${CODE_FONT} font-size="6" letter-spacing=".6" fill="${GREEN}">LIVE</text>`,
      `<path d="M-75 -12H75" stroke="#fff" stroke-opacity=".08"/>`,
      viewRow(-2, "", ["4415", "310.00", "0"]),
      viewRow(10, "-1", ["4417", "1240.00", "3"]),
      viewRow(22, "+1", ["4417", "1280.00", "2"]),
    ].join(""),
    live: VIEW_LIVE_DOT,
  },
  // A bar chart with no labels. The bars are plain but for three: one green,
  // one pink, and the last one, lit, in lavender.
  chart: {
    width: 128,
    height: 64,
    content: [
      `<path d="M-54 22.5H54" stroke="#fff" stroke-opacity=".12"/>`,
      ...(
        [
          [9],
          [15],
          [11],
          [21, GREEN],
          [17],
          [26],
          [19, PINK],
          [31],
          [24],
          [38, LAVENDER, 0.85],
        ] as [number, string?, number?][]
      ).map(
        ([height, colour, opacity], i) =>
          `<rect x="${-52 + i * 10.6}" y="${22 - height}" width="6" height="${height}" rx="1.5" fill="${colour ?? "#fff"}" fill-opacity="${opacity ?? (colour ? 0.55 : 0.16)}"/>`,
      ),
    ].join(""),
  },
  // The same customer as a JSON record.
  json: {
    width: 124,
    height: 64,
    content: [
      `<text x="-52" y="-15" ${PANEL_TEXT}>${coloured(SYNTAX.punctuation, "{")}</text>`,
      `<text x="-42" y="-4" ${PANEL_TEXT}>${coloured(SYNTAX.keyword, '"name"')}${coloured(SYNTAX.punctuation, ":")} ${coloured(SYNTAX.string, '"Rhea Patel"')}${coloured(SYNTAX.punctuation, ",")}</text>`,
      `<text x="-42" y="7" ${PANEL_TEXT}>${coloured(SYNTAX.keyword, '"open_orders"')}${coloured(SYNTAX.punctuation, ":")} ${coloured(SYNTAX.number, "2")}</text>`,
      `<text x="-52" y="18" ${PANEL_TEXT}>${coloured(SYNTAX.punctuation, "}")}</text>`,
    ].join(""),
  },
};

// Where things go on the globe. Distances across are in pixels from the top
// of the circle (negative is to the left), depths are in pixels in from the
// lit edge. The SQL and the panels stay clear of the column the auth box
// covers.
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
  // Blocks of SQL. The lines of a block are written under each other, the
  // first between this ring (0 is the outer one) and the next one in, and
  // all start in line, this far across.
  sql: { across: number; ring: number; lines: string[]; minHeight?: number }[];
  // Short glows of colour along a ring, like the ones on the lines: the
  // ring, where the glow starts, how long it is (negative runs to the left),
  // and its colour.
  pulses: [number, number, number, string][];
  // The panels: which one, how far across its centre is, and how deep.
  panels: {
    kind: keyof typeof GLOBE_PANELS;
    across: number;
    depth: number;
    minHeight?: number;
    // Drawn this many times its size.
    scale?: number;
    // Only drawn in a window at least this wide.
    minWidth?: number;
  }[];
};
// The top of the globe is on the line of "or use your work email" on the
// sign-in box, in a window of any height.
//
// What is on it is spread out across it and kept abstract, as small things
// lying on the curve, and none of it is under the box: a view as SQL along
// the rings and a chart on the left, the SUBSCRIBE and the customer as a
// record on the right, and low down, either side of the box, the agent's read
// and the view with its breathing LIVE mark. The ones out at the sides and
// at the bottom run off the edges of a smaller window, as the globe does.
const FORM_PANEL_SCALE = 1.3;
const GLOBE_LAYOUT: GlobeLayout = {
  shape: { radius: 1900, rings: 24 },
  left: { full: 760, reach: 1060 },
  right: { full: 760, reach: 1060 },
  colours: [
    [GREEN, -560],
    [LAVENDER, 0],
    [PINK, 560],
  ],
  sql: [
    {
      across: -530,
      ring: 1,
      // Customers change their data in their own database, not in
      // Materialize, so this is SQL they run in Materialize: the view over
      // their orders from the walkthrough on materialize.com.
      lines: [
        "CREATE VIEW order_stats AS",
        "SELECT customer_id,",
        "  count(*) AS open_orders",
        "FROM orders WHERE status = 'open'",
        "GROUP BY customer_id;",
      ],
    },
    {
      across: 300,
      ring: 1,
      lines: ["SUBSCRIBE TO", "customer_context;"],
    },
  ],
  pulses: [
    [4, -250, 60, AMBER],
    [7, 470, -70, GREEN],
  ],
  panels: [
    { kind: "chart", across: -740, depth: 150, scale: FORM_PANEL_SCALE },
    { kind: "terminal", across: -420, depth: 300, scale: FORM_PANEL_SCALE },
    { kind: "view", across: 420, depth: 250, scale: FORM_PANEL_SCALE },
    { kind: "json", across: 780, depth: 150, scale: FORM_PANEL_SCALE },
  ],
};
// Where a panel lies: its centre, in pixels from the point the globe is drawn
// around, the angle it is turned by, and its scale.
const globePanelPlace = (
  { across, depth, scale = 1 }: GlobeLayout["panels"][number],
  shape: GlobeShape,
) => {
  const radius = shape.radius - depth;
  const onCurve = Math.asin(across / radius);
  return {
    x: radius * Math.sin(onCurve),
    y: shape.radius - radius * Math.cos(onCurve),
    angle: onCurve,
    scale,
  };
};
const degrees = (angle: number) => ((angle * 180) / Math.PI).toFixed(1);
// The contents of a panel are drawn a little dimmed.
const GLOBE_PANEL_CONTENT_OPACITY = 0.8;

const buildGlobeSvg = (
  centre: string,
  layout: GlobeLayout,
  // Without the mark beside LIVE, where the page draws that mark itself, see
  // `globeLiveDot`.
  { liveDot = true }: { liveDot?: boolean } = {},
) => {
  const { left, right, shape } = layout;
  const centreDown = shape.radius;
  const ringRadius = (ring: number) =>
    shape.radius - GLOBE_RING_INSET - ring * GLOBE_RING_GAP;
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
  // The fade to the sides, for one point.
  const sideFade = (x: number) => {
    const side = x < 0 ? left : right;
    return Math.min(
      1,
      Math.max(0, (side.reach - Math.abs(x)) / (side.reach - side.full)),
    );
  };
  // How much fainter things get with depth: the rings fade towards the
  // bottom of the page, but not to nothing.
  const depthFade = (ring: number) =>
    0.14 + 0.86 * Math.max(0, 1 - ring / shape.rings) ** 1.5;

  // Things with a `minHeight` get a class, and a media query hides the class
  // in a shorter window. A media query in an SVG background is measured
  // against the page.
  const minHeights = new Set<number>();
  const tallOnly = (minHeight?: number) => {
    if (!minHeight) return "";
    minHeights.add(minHeight);
    return ` class="tall${minHeight}"`;
  };
  // A panel can also need a window at least this wide.
  const minWidths = new Set<number>();
  const sizeClasses = (minHeight?: number, minWidth?: number) => {
    const classes = [
      minHeight && (minHeights.add(minHeight), `tall${minHeight}`),
      minWidth && `wide${minWidth}`,
    ].filter(Boolean);
    return classes.length ? ` class="${classes.join(" ")}"` : "";
  };

  // The panels lie on the globe, turned to follow its curve.
  let panels = "";
  const panelPlaces = layout.panels.map((panel) => {
    const definition: {
      width: number;
      height: number;
      content: string;
      live?: LiveMark;
    } = GLOBE_PANELS[panel.kind];
    const { width, height, live } = definition;
    const content = `${definition.content}${live && liveDot ? liveMarkup(live) : ""}`;
    const { x, y, angle, scale } = globePanelPlace(panel, shape);
    if (panel.minWidth) minWidths.add(panel.minWidth);
    panels += [
      `<g${sizeClasses(panel.minHeight, panel.minWidth)} transform="translate(${x.toFixed(1)} ${y.toFixed(1)}) rotate(${degrees(angle)}) scale(${scale})">`,
      // The page colour under the panel hides the dots, and the panel itself
      // is a shade lighter than the globe.
      `<rect x="${-width / 2}" y="${-height / 2}" width="${width}" height="${height}" rx="7" fill="${SURFACE}"/>`,
      `<rect x="${-width / 2}" y="${-height / 2}" width="${width}" height="${height}" rx="7" fill="#fff" fill-opacity=".045" stroke="url(#panelEdge)"/>`,
      `<g opacity="${GLOBE_PANEL_CONTENT_OPACITY}">${content}</g></g>`,
    ].join("");
    return { x, y, angle, width: width * scale, height: height * scale };
  });
  // Whether a point is on a panel, or within a few pixels of one.
  const isOnPanel = (x: number, y: number) =>
    panelPlaces.some((panel) => {
      const [dx, dy] = [x - panel.x, y - panel.y];
      const [cos, sin] = [Math.cos(panel.angle), Math.sin(panel.angle)];
      return (
        Math.abs(dx * cos + dy * sin) < panel.width / 2 + 7 &&
        Math.abs(dy * cos - dx * sin) < panel.height / 2 + 7
      );
    });

  // The SQL follows the curve: each line is text on an arc half way between
  // two rings, and the lines of a block start at the same angle.
  let sqlArcs = "";
  let sql = "";
  let sqlLines = 0;
  // Stretches of ring that marks keep out of: beside the SQL, and under the
  // glows.
  const keptClear: { ring: number; from: number; to: number }[] = [];
  for (const block of layout.sql) {
    const from = Math.asin(
      block.across / (ringRadius(block.ring) - GLOBE_RING_GAP / 2),
    );
    block.lines.forEach((line, i) => {
      const ring = block.ring + i;
      const radius = ringRadius(ring) - GLOBE_RING_GAP / 2;
      const to = from + (line.length * GLOBE_SQL_ADVANCE) / radius;
      const id = `sql${sqlLines++}`;
      // The arc is a little longer than the text, in case the reader's font
      // is wider than most.
      sqlArcs += `<path id="${id}" d="M${point(radius, from)}A${radius} ${radius} 0 0 1 ${point(radius, to + 0.08)}"/>`;
      const opacity =
        0.8 *
        (0.3 + 0.7 * depthFade(ring + 0.5)) *
        sideFade(pointAt(radius, (from + to) / 2)[0]);
      sql += `<text${tallOnly(block.minHeight)} opacity="${opacity.toFixed(2)}"><textPath href="#${id}">${sqlMarkup(line)}</textPath></text>`;
      // A line of SQL has a ring either side of it.
      keptClear.push({ ring, from: from - 0.02, to: to + 0.02 });
      keptClear.push({ ring: ring + 1, from: from - 0.02, to: to + 0.02 });
    });
  }

  // The glows run along a ring, bright at the leading end.
  let pulseGradients = "";
  let pulses = "";
  layout.pulses.forEach(([ring, across, length, colour], i) => {
    const radius = ringRadius(ring);
    const from = Math.asin(across / radius);
    const to = from + length / radius;
    const [[x1, y1], [x2, y2]] = [pointAt(radius, from), pointAt(radius, to)];
    pulseGradients += `<linearGradient id="pulse${i}" gradientUnits="userSpaceOnUse" x1="${x1.toFixed(1)}" y1="${y1.toFixed(1)}" x2="${x2.toFixed(1)}" y2="${y2.toFixed(1)}"><stop stop-color="${colour}" stop-opacity="0"/><stop offset=".8" stop-color="${colour}"/><stop offset="1" stop-color="${colour}" stop-opacity="0"/></linearGradient>`;
    pulses += `<path d="M${point(radius, from)}A${radius} ${radius} 0 0 ${length > 0 ? 1 : 0} ${point(radius, to)}" stroke="url(#pulse${i})" opacity="${(0.4 + 0.5 * depthFade(ring)).toFixed(2)}"/>`;
    keptClear.push({
      ring,
      from: Math.min(from, to) - 0.02,
      to: Math.max(from, to) + 0.02,
    });
  });

  // Whether a dot on a ring is somewhere marks keep out of.
  const isKeptClear = (ring: number, angle: number) =>
    keptClear.some(
      (place) => ring === place.ring && angle > place.from && angle < place.to,
    );

  // The same marks in the same places on every load: a small seeded
  // generator, not Math.random.
  let seed = 11;
  const random = () => {
    seed = (seed * 16807) % 2147483647;
    return seed / 2147483647;
  };
  const colours = [GREEN, PINK, AMBER, LAVENDER];
  let colouredMarks = 0;
  // The marks are taken from a shuffled bag, so each appears about as often
  // as the others, and the bag is filled again when it is empty.
  let bag: GlobeMark[] = [];
  const nextMark = () => {
    if (!bag.length) {
      bag = [...GLOBE_MARKS];
      for (let i = bag.length - 1; i > 0; i--) {
        const j = Math.floor(random() * (i + 1));
        [bag[i], bag[j]] = [bag[j], bag[i]];
      }
    }
    return bag.pop() as GlobeMark;
  };
  const placedMarks: [number, number][] = [];
  const isNearMark = (x: number, y: number) =>
    placedMarks.some(
      ([markX, markY]) => Math.hypot(x - markX, y - markY) < GLOBE_MARK_GAP,
    );

  let rings = "";
  let marks = "";
  for (let ring = 0; ring < shape.rings; ring++) {
    const radius = ringRadius(ring);
    const dotAngle = GLOBE_DOT_SPACING / radius;
    const shift = ringShift(ring);
    // Each ring is an arc drawn as dots. Either side of the top it runs a
    // whole number of dots, so a dot's place does not depend on where the arc
    // starts, and it stops at the end of the fade or as deep as a tall
    // window shows the globe, whichever comes first.
    const dotsToOneSide = (side: { reach: number }) => {
      const furthest = Math.min(
        Math.asin(Math.min(1, side.reach / radius)),
        Math.acos(Math.max(-1, (centreDown - GLOBE_DEPTH_SHOWN) / radius)),
      );
      return Math.floor(furthest / dotAngle - shift) + shift;
    };
    const dotsLeft = dotsToOneSide(left);
    const dotsRight = dotsToOneSide(right);

    // Some dots become marks. A mark takes the place of its dot, and is
    // turned to stand on the ring. Where a mark sits, the arc stops one dot
    // before it and starts again one dot after it.
    let arcs = "";
    let arcFrom = -dotsLeft;
    const arc = (from: number, to: number) =>
      from > to
        ? ""
        : `M${point(radius, from * dotAngle)}A${radius} ${radius} 0 0 1 ${point(radius, to * dotAngle)}`;
    for (let dot = -dotsLeft; dot <= dotsRight; dot++) {
      const [isMark, isColoured, strength] = [
        random() < 1 / GLOBE_DOTS_PER_MARK,
        random() < GLOBE_COLOURED_SHARE,
        random(),
      ];
      if (!isMark) continue;
      const angle = dot * dotAngle;
      const [x, y] = pointAt(radius, angle);
      const opacity =
        (isColoured
          ? GLOBE_MARK_STRENGTH.coloured
          : GLOBE_MARK_STRENGTH.plain) *
        (0.25 + 0.75 * depthFade(ring)) *
        sideFade(x) *
        // Not all marks are as strong: some are half as strong or less, so
        // they sit further back.
        (strength < GLOBE_FAINT_SHARE
          ? 0.3 + 0.25 * (strength / GLOBE_FAINT_SHARE)
          : 1);
      // No marks where they would be too faint to read, where marks are kept
      // out, on a panel, or close to another mark.
      if (
        opacity < 0.035 ||
        isKeptClear(ring, angle) ||
        isOnPanel(x, y) ||
        isNearMark(x, y)
      ) {
        continue;
      }
      placedMarks.push([x, y]);
      arcs += arc(arcFrom, dot - 1);
      arcFrom = dot + 1;
      marks += [
        `<g transform="translate(${x.toFixed(1)} ${y.toFixed(1)}) rotate(${degrees(angle)})"`,
        // The coloured marks take the colours in turn, so no colour is left
        // out of a small part of the globe.
        ` color="${isColoured ? colours[colouredMarks++ % colours.length] : GLOBE_DOT_COLOUR}" opacity="${opacity.toFixed(2)}">`,
        globeMark(nextMark(), GLOBE_SYMBOL_SCALE),
        `</g>`,
      ].join("");
    }
    arcs += arc(arcFrom, dotsRight);
    rings += `<path d="${arcs}" stroke-opacity="${(GLOBE_DOT_STRENGTH * depthFade(ring)).toFixed(2)}"/>`;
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
    `<svg xmlns="http://www.w3.org/2000/svg">`,
    // The SQL and the panels need the room of a wide window, as the lines
    // do.
    `<style>${CODE_FONT_FACE}@media (max-width:${AUTH_WIDE_MIN_WIDTH_PX - 1}px){.wide{display:none}}${[...minHeights].map((minHeight) => `@media (max-height:${minHeight - 1}px){.tall${minHeight}{display:none}}`).join("")}${[...minWidths].map((minWidth) => `@media (max-width:${minWidth - 1}px){.wide${minWidth}{display:none}}`).join("")}</style><defs>`,
    // The rings fade out to both sides, in pixels from the top of the circle.
    `<linearGradient id="sides" gradientUnits="userSpaceOnUse" x1="${-left.reach}" x2="${right.reach}" y1="0" y2="0">${dotsStop(-left.reach, 0)}${dotsStop(-left.full, 1)}${dotsStop(right.full, 1)}${dotsStop(right.reach, 0)}</linearGradient>`,
    `<linearGradient id="band" gradientUnits="userSpaceOnUse" x1="${bandFrom}" x2="${bandTo}" y1="0" y2="0">${bandStop(bandFrom, layout.colours[0][0], 0)}${layout.colours.map(([colour, x]) => bandStop(x, colour, GLOBE_BAND_OPACITY)).join("")}${bandStop(bandTo, layout.colours[layout.colours.length - 1][0], 0)}</linearGradient>`,
    `<radialGradient id="cover" gradientUnits="userSpaceOnUse" cx="0" cy="${centreDown}" r="${shape.radius}">${coverStop(GLOBE_BAND_DEPTH, 1)}${coverStop(GLOBE_BAND_DEPTH * 0.55, 0.82)}${coverStop(GLOBE_BAND_DEPTH * 0.25, 0.5)}${coverStop(GLOBE_BAND_DEPTH * 0.08, 0.2)}${coverStop(0, 0)}</radialGradient>`,
    // Panels are lit from the top, like the tiles on the lines.
    `<linearGradient id="panelEdge" x1="0" y1="0" x2="0" y2="1"><stop stop-color="#fff" stop-opacity=".2"/><stop offset="1" stop-color="#fff" stop-opacity=".06"/></linearGradient>`,
    sqlArcs,
    pulseGradients,
    `</defs><svg x="${centre}" overflow="visible">`,
    onDivider(
      [
        `<g transform="translate(0 ${-globeLift(shape)})">`,
        `${globe} fill="url(#band)"/>${globe} fill="url(#cover)"/>${globe} fill="${GLOBE_FILL}"/>`,
        `<g fill="none" stroke="url(#sides)" stroke-width="1.6" stroke-linecap="round" stroke-dasharray="0.01 ${GLOBE_DOT_SPACING}">${rings}</g>`,
        `<g fill="none" stroke-width="1" stroke-linecap="round">${pulses}</g>`,
        marks,
        `<g class="wide"><g ${CODE_FONT} font-size="${GLOBE_SQL_SIZE}" letter-spacing="${GLOBE_SQL_SPACING}" dominant-baseline="central">${sql}</g>${panels}</g>`,
        `</g>`,
      ].join(""),
    ),
    `</svg></svg>`,
  ].join("");
};

/**
 * The mark beside LIVE on the view, for a page that draws the globe without
 * it and lays the mark over it, breathing slowly. The view is kept up to date
 * all the time, and this is the one thing on the globe that says so.
 *
 * Its band is placed from the same line as the globe, with the mark painted
 * in its middle as a gradient. So the mark sits exactly
 * where the globe would draw it, and a breath only changes how strong the
 * band is, which a browser does without drawing anything again.
 */
const globeLiveDot = (
  centre: string,
  layout: GlobeLayout,
): AuthMotionPiece[] => {
  const panel = layout.panels.find(({ kind }) => "live" in GLOBE_PANELS[kind]);
  if (!panel) return [];
  const live = (GLOBE_PANELS[panel.kind] as { live: LiveMark }).live;
  // The panel is turned and scaled, and the mark with it.
  const { shape } = layout;
  const { x, y, angle, scale } = globePanelPlace(panel, shape);
  const [across, down, radius] = [
    live.across * scale,
    live.down * scale,
    live.radius * scale,
  ];
  const dotX = x + across * Math.cos(angle) - down * Math.sin(angle);
  // Pixels under the line the globe is drawn from.
  const dotDown =
    y + across * Math.sin(angle) + down * Math.cos(angle) - globeLift(shape);
  const bandFrom = Math.floor(dotDown - radius) - MOTION_BAND_MARGIN;
  const bandTo = Math.ceil(dotDown + radius) + MOTION_BAND_MARGIN;
  // That line is on a half pixel in a window with an odd height, and a box
  // that starts on a half pixel is moved to a whole one, which would take the
  // mark half a pixel off its place. So the top of the band is rounded up the
  // page and its bottom down the page: the band grows by a pixel, and its
  // middle stays where the mark is. A browser that cannot round skips the
  // second value of each pair and keeps the first.
  const top = `calc(${DIVIDER_TOP_CSS} + ${bandFrom}px)`;
  const bottom = `calc(100% - ${DIVIDER_TOP_CSS} - ${bandTo}px)`;
  const band = `top:${top};top:round(down,${top},1px);bottom:${bottom};bottom:round(down,${bottom},1px)`;
  // A disc with a soft edge one pixel wide, which is how a browser draws the
  // edge of a small circle, in the middle of the band.
  const disc = `radial-gradient(circle at calc(${centre} + ${dotX.toFixed(1)}px) calc(50% + ${(dotDown - (bandFrom + bandTo) / 2).toFixed(1)}px), ${GREEN} ${radius - 0.5}px, transparent ${radius + 0.5}px)`;
  return [
    {
      css: `left:0;right:0;${band};background-image:${disc};opacity:${GLOBE_PANEL_CONTENT_OPACITY};animation:mz-auth-live ${LIVE_DOT_SECONDS}s ease-in-out infinite`,
      keyframes: `@keyframes mz-auth-live{50%{opacity:${(GLOBE_PANEL_CONTENT_OPACITY * LIVE_DOT_LOW).toFixed(2)}}}`,
      minHeight: panel.minHeight,
      // Like the panel, only in a window wide enough for it.
      minWidth: Math.max(AUTH_WIDE_MIN_WIDTH_PX, panel.minWidth ?? 0),
    },
  ];
};

// The top of the page, over the box: a soft light from above, so the top is
// not flat black. It is the cool white of the globe's dots with a little
// lavender in it, and faint: the page stays dark.
const FORM_TOP_LIGHT = `radial-gradient(ellipse 860px 480px at 50% -140px, rgba(190, 176, 255, 0.13), rgba(190, 176, 255, 0.05) 55%, transparent 78%)`;

// Either side of the box, above the globe: the tiles of the materialize.com
// hero, and a few of the globe's shapes, left lying about with nothing
// joining them. They are faint, and some are larger and fainter than others,
// so they sit at different depths behind the box and do not ask to be read.
// Each is placed across from the middle of the page and down from the top of
// a 900px window, in pixels, with its width and how strong it is. They move
// with the box in other windows.
type FieldTile = [number, number, Icon, number, number];
// The line the page is drawn from, in a 900px window.
const FIELD_DIVIDER_TOP_PX = 900 / 2 + DIVIDER_BELOW_MIDDLE_PX;
const FIELD_TILES: FieldTile[] = [
  [-340, 168, "table", 30, 0.32],
  [-500, 286, "database", 46, 0.4],
  [-690, 150, "stream", 30, 0.2],
  [-400, 448, "filter", 32, 0.26],
  [-610, 420, "terminal", 40, 0.3],
  [-830, 300, "layers", 56, 0.12],
  [-980, 470, "code", 30, 0.1],
  [350, 214, "activity", 32, 0.3],
  [530, 318, "agent", 46, 0.4],
  [720, 162, "cloud", 30, 0.2],
  [410, 470, "bars", 36, 0.28],
  [660, 474, "code", 30, 0.22],
  [880, 330, "database", 56, 0.12],
  [1010, 196, "table", 30, 0.1],
];
// The globe's shapes and symbols, a few more of them over the dark top of the
// page: which one, where, in which colour, how large and how strong. They are
// spread out with room around each, at least 90px from each other and from
// the tiles, and some are much fainter than others.
type FieldMark = [GlobeMark, number, number, string, number, number];
// The strengths above are all scaled by this, to keep the marks faint.
const FIELD_MARK_STRENGTH = 0.75;
const FIELD_MARKS: FieldMark[] = [
  ["square", -420, 110, GLOBE_DOT_COLOUR, 1.6, 0.16],
  ["sigma", -580, 206, AMBER, 1.5, 0.45],
  ["omega", -300, 330, GLOBE_DOT_COLOUR, 1.4, 0.3],
  ["infinity", -740, 236, LAVENDER, 1.5, 0.4],
  ["triangle", -520, 522, GREEN, 1.5, 0.22],
  ["root", -880, 410, GLOBE_DOT_COLOUR, 1.4, 0.12],
  ["pi", 300, 130, GLOBE_DOT_COLOUR, 1.4, 0.18],
  ["phi", 470, 108, PINK, 1.5, 0.4],
  ["diamond", 640, 260, GREEN, 1.5, 0.38],
  ["partial", 310, 360, GLOBE_DOT_COLOUR, 1.4, 0.32],
  ["nabla", 800, 420, AMBER, 1.5, 0.35],
  ["lambda", 560, 560, LAVENDER, 1.5, 0.32],
  ["plus", -200, 44, GLOBE_DOT_COLOUR, 1.4, 0.12],
  ["integral", -640, 70, GLOBE_DOT_COLOUR, 1.5, 0.2],
  ["times", -900, 150, PINK, 1.4, 0.18],
  ["equals", 230, 60, GLOBE_DOT_COLOUR, 1.3, 0.12],
  ["star", 640, 50, AMBER, 1.4, 0.2],
  ["infinity", 900, 90, GLOBE_DOT_COLOUR, 1.5, 0.14],
  ["sigma", 950, 520, GLOBE_DOT_COLOUR, 1.4, 0.12],
];
const formField = () => {
  const tiles = FIELD_TILES.map(([x, y, icon, size, opacity]) => {
    const half = size / 2;
    return [
      `<g transform="translate(${x} ${y})" opacity="${opacity}">`,
      `<rect x="${-half}" y="${-half}" width="${size}" height="${size}" rx="${(size * 0.28).toFixed(1)}" fill="url(#tileFill)" stroke="url(#tileEdge)"/>`,
      iconMarkup(icon, size * TILE_ICON_SHARE, 0.8, ICON_STROKE),
      `</g>`,
    ].join("");
  }).join("");
  const marks = FIELD_MARKS.map(
    ([mark, x, y, colour, scale, opacity]) =>
      `<g transform="translate(${x} ${y})${mark in GLOBE_SHAPES ? ` scale(${scale})` : ""}" color="${colour}" opacity="${(opacity * FIELD_MARK_STRENGTH).toFixed(2)}">${globeMark(mark, scale)}</g>`,
  ).join("");
  return [
    `<svg xmlns="http://www.w3.org/2000/svg">`,
    `<style>@media (max-width:${AUTH_FIELD_MIN_WIDTH_PX - 1}px){.field{display:none}}</style><defs>`,
    // Tiles are lit from the top, like the auth box.
    `<linearGradient id="tileFill" x1="0" y1="0" x2="0" y2="1"><stop stop-color="#1f1f25"/><stop offset="1" stop-color="#131317"/></linearGradient>`,
    `<linearGradient id="tileEdge" x1="0" y1="0" x2="0" y2="1"><stop stop-color="#fff" stop-opacity=".28"/><stop offset="1" stop-color="#fff" stop-opacity=".08"/></linearGradient>`,
    `</defs><svg class="field" x="50%" overflow="visible">${onDivider(`<g transform="translate(0 ${-FIELD_DIVIDER_TOP_PX})">${tiles}${marks}</g>`)}</svg></svg>`,
  ].join("");
};
const FORM_FIELD = svgBackground(formField());

// The page: the field of tiles either side of the box, and the horizon under
// it. `still` is the whole page as one background. For a page that moves,
// `withoutLiveDot` is the page without the mark beside LIVE, and `pieces` is
// that mark on its own, which breathes.
const centredPage = (layout: GlobeLayout) => {
  const page = (liveDot: boolean) =>
    [
      FORM_FIELD,
      svgBackground(buildGlobeSvg("50%", layout, { liveDot })),
      horizonEdge("50%", layout.shape),
      FORM_TOP_LIGHT,
      `linear-gradient(${SURFACE}, ${SURFACE})`,
    ].join(", ");
  return {
    still: page(true),
    withoutLiveDot: page(false),
    pieces: globeLiveDot("50%", layout),
  };
};

/**
 * The background of every auth page, built once. `still` is the whole page as
 * one background, for every page but sign-in and for a reader who has asked
 * for less motion. On sign-in the mark beside LIVE breathes: the page is drawn
 * from `withoutLiveDot` with `pieces` on top. See `AuthBackdropLayers`.
 *
 * This module is only loaded on the auth pages, see `AuthPageBackdrop`.
 */
export const authPageBackground = centredPage(GLOBE_LAYOUT);
