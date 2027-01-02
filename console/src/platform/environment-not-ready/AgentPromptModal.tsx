// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.
import {
  Box,
  chakra,
  Flex,
  ModalBody,
  ModalCloseButton,
  ModalContent,
  ModalFooter,
  ModalHeader,
  ModalOverlay,
  Text,
} from "@chakra-ui/react";
import React from "react";

import { AuthLink } from "~/components/authPageComponents";
import { Modal } from "~/components/Modal";
import { AUTH_FONTS, AUTH_TEXT_RENDERING } from "~/theme/authPage";

import { AgentPromptBlock, AgentPromptParts } from "./agentPrompt";
import { PromptTokenKind, tokenizePromptCode } from "./promptSyntax";
import {
  DIALOG_CONTAINER,
  LINK_COLORS,
  MONO_LABEL,
  NO_MOTION,
  overlayStyle,
  PHONE,
  PRIMARY_FILL,
  PRIMARY_FILL_HOVER,
} from "./waitingScreenStyles";
import { WS, WS_VARIABLES } from "./waitingScreenTheme";

export const AppPasswordLink = () => (
  <AuthLink {...LINK_COLORS} href="/access/app-passwords" isExternal>
    app password
  </AuthLink>
);

export const CopyPromptLabel = ({ isCopied }: { isCopied: boolean }) => (
  <>
    {isCopied && <span aria-hidden>✓ </span>}
    {isCopied ? "Copied" : "Copy prompt"}
  </>
);

const FOCUS = {
  outline: `2px solid ${WS.purple200}`,
  outlineOffset: "2px",
  boxShadow: "none",
};

const CODE_THEME = {
  background: WS.inputBackground,
  text: WS.codeText,
  keyword: WS.codeKeyword,
  builtIn: WS.codeBuiltIn,
  attribute: WS.codeAttribute,
  string: WS.codeString,
};

const TOKEN_COLORS: Record<PromptTokenKind, string> = {
  command: CODE_THEME.keyword,
  name: CODE_THEME.builtIn,
  label: CODE_THEME.attribute,
  placeholder: CODE_THEME.attribute,
  string: CODE_THEME.string,
  option: CODE_THEME.text,
};

/** A line of code with its pieces coloured. Its text does not change. */
const CodeLine = ({ line }: { line: string }) => (
  <>
    {tokenizePromptCode(line).map((token, index) =>
      token.kind ? (
        <chakra.span key={index} color={TOKEN_COLORS[token.kind]}>
          {token.text}
        </chakra.span>
      ) : (
        token.text
      ),
    )}
  </>
);

/** Words are set as a paragraph. Commands and names keep their lines. */
const Block = ({ block }: { block: AgentPromptBlock }) =>
  block.kind === "text" ? (
    <Text fontSize="15px" lineHeight="1.55" color={WS.text}>
      {block.lines.join(" ")}
    </Text>
  ) : (
    <Box
      as="pre"
      padding="10px 12px"
      border={`1px solid ${WS.line}`}
      borderRadius="10px"
      background={CODE_THEME.background}
      fontFamily={AUTH_FONTS.mono}
      fontSize="12.5px"
      lineHeight="1.6"
      color={CODE_THEME.text}
      whiteSpace="pre-wrap"
      overflowWrap="anywhere"
    >
      {block.lines.map((line, index) => (
        <React.Fragment key={index}>
          {index > 0 && "\n"}
          <CodeLine line={line} />
        </React.Fragment>
      ))}
    </Box>
  );

/** The agent prompt laid out to be read. It copies the same prompt as plain text. */
export const AgentPromptModal = ({
  isOpen,
  onClose,
  parts,
  workloadName,
  manualPrompt,
  canCopy,
  isCopied,
  onCopy,
}: {
  isOpen: boolean;
  onClose: () => void;
  parts: AgentPromptParts;
  workloadName?: string;
  manualPrompt?: string;
  /** Not until the prompt has the environment's addresses in it. */
  canCopy: boolean;
  isCopied: boolean;
  onCopy: () => void;
}) => (
  <Modal
    isOpen={isOpen}
    onClose={onClose}
    size="2xl"
    isCentered
    scrollBehavior="inside"
    portalProps={{ containerRef: DIALOG_CONTAINER }}
  >
    <ModalOverlay sx={overlayStyle(true)} />
    <ModalContent
      height={manualPrompt ? "100%" : undefined}
      border={`1px solid ${WS.line}`}
      // The theme makes a modal a full-screen sheet on small screens.
      borderRadius={{ base: "0", lg: "18px" }}
      background={`linear-gradient(180deg, ${WS.cardTop}, ${WS.cardBottom})`}
      boxShadow={`0 30px 60px -30px ${WS.cardShadow}`}
      color={WS.text}
      fontFamily={AUTH_FONTS.body}
      sx={{ ...AUTH_TEXT_RENDERING, ...WS_VARIABLES }}
    >
      <Text
        {...MONO_LABEL}
        padding="26px 32px 0"
        sx={{ [PHONE]: { paddingX: "22px" } }}
      >
        {workloadName ?? "For your coding agent"}
      </Text>
      <ModalHeader
        as="h2"
        padding="8px 32px 0"
        fontFamily={AUTH_FONTS.display}
        fontSize="26px"
        fontWeight="400"
        lineHeight="1.2"
        letterSpacing="-0.025em"
        sx={{ [PHONE]: { paddingX: "22px" } }}
      >
        Agent prompt
      </ModalHeader>
      <ModalCloseButton
        top="20px"
        right="20px"
        color={WS.textMuted}
        _hover={{
          background: WS.submitHover,
          color: WS.text,
        }}
        _focusVisible={FOCUS}
      />
      <ModalBody padding="14px 32px 8px" sx={{ [PHONE]: { paddingX: "22px" } }}>
        {manualPrompt ? (
          <chakra.textarea
            aria-label="Prompt to copy manually"
            readOnly
            value={manualPrompt}
            onFocus={(event) => event.currentTarget.select()}
            width="100%"
            display="block"
            height="100%"
            resize="none"
            padding="12px"
            color={WS.text}
            background={WS.inputBackground}
            border={`1px solid ${WS.line}`}
            borderRadius="10px"
            fontFamily={AUTH_FONTS.mono}
            fontSize={{ base: "16px", lg: "14px" }}
            _focusVisible={FOCUS}
          />
        ) : (
          <>
            <Text fontSize="15px" lineHeight="1.55" color={WS.textMuted}>
              {parts.intro.join(" ")}
            </Text>
            <Flex
              as="ol"
              direction="column"
              gap="18px"
              margin="20px 0 12px"
              listStyleType="none"
            >
              {parts.steps.map((blocks, index) => (
                <Flex as="li" key={index} gap="14px">
                  <Text
                    aria-hidden
                    flex="none"
                    width="20px"
                    fontFamily={AUTH_FONTS.mono}
                    fontSize="13px"
                    // Sits on the first line of the step's text.
                    lineHeight="23px"
                    color={WS.purple200}
                  >
                    {index + 1}
                  </Text>
                  <Flex direction="column" gap="10px" flex="1" minWidth="0">
                    {blocks.map((block, blockIndex) => (
                      <Block key={blockIndex} block={block} />
                    ))}
                  </Flex>
                </Flex>
              ))}
            </Flex>
          </>
        )}
      </ModalBody>
      <ModalFooter
        gap="16px"
        justifyContent="space-between"
        padding="14px 32px"
        borderTop={`1px solid ${WS.hairline}`}
        sx={{
          [PHONE]: {
            paddingX: "22px",
            flexDirection: "column",
            alignItems: "stretch",
          },
        }}
      >
        <Text fontSize="13px" lineHeight="19.5px" color={WS.textSubtle}>
          {manualPrompt ? (
            <chakra.span role="alert">
              Couldn’t copy. Select the text above and copy it manually.
            </chakra.span>
          ) : canCopy ? (
            "Paste into Claude Code, Cursor or Codex."
          ) : (
            "You can copy it once your environment has an address."
          )}{" "}
          You’ll need an <AppPasswordLink />.
        </Text>
        <chakra.button
          type="button"
          disabled={!canCopy}
          onClick={onCopy}
          aria-live="polite"
          flex="none"
          height="44px"
          paddingX="24px"
          minWidth="146px"
          border={`1px solid ${WS.line}`}
          borderRadius="999px"
          borderColor={canCopy ? "transparent" : WS.line}
          background={canCopy ? PRIMARY_FILL : WS.buttonBackground}
          color={canCopy ? WS.primaryText : WS.textFaint}
          fontFamily={AUTH_FONTS.display}
          fontSize="15px"
          transition="background-color 0.15s ease, border-color 0.15s ease"
          _focusVisible={FOCUS}
          sx={{
            "&:hover:not(:disabled)": {
              background: PRIMARY_FILL_HOVER,
            },
            "&:disabled": { cursor: "default" },
            ...NO_MOTION,
          }}
        >
          <CopyPromptLabel isCopied={isCopied} />
        </chakra.button>
      </ModalFooter>
    </ModalContent>
  </Modal>
);
