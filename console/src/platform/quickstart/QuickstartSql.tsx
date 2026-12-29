// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { chakra } from "@chakra-ui/react";
import { classHighlighter, highlightTree } from "@lezer/highlight";
import React from "react";

import dialect from "~/components/CommandBlock/mzDialect";
import { WS } from "~/platform/environment-not-ready/waitingScreenTheme";
import { AUTH_FONTS } from "~/theme/authPage";

const QuickstartSql = ({ sql }: { sql: string }) => {
  const tokens = React.useMemo(() => {
    const parts: React.ReactNode[] = [];
    let cursor = 0;
    highlightTree(
      dialect.language.parser.parse(sql),
      classHighlighter,
      (from, to, classes) => {
        parts.push(
          sql.slice(cursor, from),
          <span key={from} className={classes}>
            {sql.slice(from, to)}
          </span>,
        );
        cursor = to;
      },
    );
    parts.push(sql.slice(cursor));
    return parts;
  }, [sql]);
  return (
    <chakra.code
      fontFamily={AUTH_FONTS.mono}
      color={WS.codeText}
      whiteSpace="pre-wrap"
      fontSize="12.5px"
      sx={{
        overflowWrap: "anywhere",
        ".tok-keyword": { color: WS.codeKeyword },
        ".tok-variableName, .tok-typeName": { color: WS.codeBuiltIn },
        ".tok-number, .tok-propertyName": { color: WS.codeAttribute },
        ".tok-string": { color: WS.codeString },
        ".tok-comment": { color: WS.textSubtle },
      }}
    >
      {tokens}
    </chakra.code>
  );
};

export default QuickstartSql;
