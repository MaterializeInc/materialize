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

import { Modal } from "~/components/Modal";
import { AUTH_COLORS, AUTH_FONTS, AUTH_TEXT_RENDERING } from "~/theme/authPage";

import { AgentPromptBlock, AgentPromptParts } from "./agentPrompt";
import { PromptTokenKind, tokenizePromptCode } from "./promptSyntax";
import { MONO_LABEL, NO_MOTION, PHONE } from "./waitingScreenStyles";

const FOCUS = {
  outline: `2px solid ${AUTH_COLORS.purple200}`,
  outlineOffset: "2px",
  boxShadow: "none",
};

/** One Dark's colours, on the page's own near-black. */
const CODE_THEME = {
  background: AUTH_COLORS.inputBackground,
  text: "#ABB2BF",
  keyword: "#61AFEF",
  builtIn: "#E6C07B",
  attribute: "#D19A66",
  string: "#98C379",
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
    <Text fontSize="15px" lineHeight="1.55" color={AUTH_COLORS.text}>
      {block.lines.join(" ")}
    </Text>
  ) : (
    <Box
      as="pre"
      // Long commands scroll sideways inside their box, and the keyboard can
      // reach them to do it.
      tabIndex={0}
      overflowX="auto"
      padding="10px 12px"
      border={`1px solid ${AUTH_COLORS.line}`}
      borderRadius="10px"
      background={CODE_THEME.background}
      fontFamily={AUTH_FONTS.mono}
      fontSize="12.5px"
      lineHeight="1.6"
      color={CODE_THEME.text}
      whiteSpace="pre"
      _focusVisible={FOCUS}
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
  canCopy,
  isCopied,
  onCopy,
}: {
  isOpen: boolean;
  onClose: () => void;
  parts: AgentPromptParts;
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
  >
    <ModalOverlay background="rgba(5, 4, 10, 0.72)" />
    <ModalContent
      border={`1px solid ${AUTH_COLORS.line}`}
      // The theme makes a modal a full-screen sheet on small screens.
      borderRadius={{ base: "0", lg: "18px" }}
      background={`linear-gradient(180deg, ${AUTH_COLORS.cardTop}, ${AUTH_COLORS.cardBottom})`}
      boxShadow={`0 30px 60px -30px ${AUTH_COLORS.cardShadow}`}
      color={AUTH_COLORS.text}
      fontFamily={AUTH_FONTS.body}
      sx={AUTH_TEXT_RENDERING}
    >
      <Text
        {...MONO_LABEL}
        padding="26px 32px 0"
        sx={{ [PHONE]: { paddingX: "22px" } }}
      >
        For your coding agent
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
        color={AUTH_COLORS.textMuted}
        _hover={{
          background: AUTH_COLORS.submitHover,
          color: AUTH_COLORS.text,
        }}
        _focusVisible={FOCUS}
      />
      <ModalBody padding="14px 32px 8px" sx={{ [PHONE]: { paddingX: "22px" } }}>
        <Text fontSize="15px" lineHeight="1.55" color={AUTH_COLORS.textMuted}>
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
                color={AUTH_COLORS.purple200}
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
      </ModalBody>
      <ModalFooter
        gap="16px"
        justifyContent="space-between"
        padding="14px 32px"
        borderTop={`1px solid ${AUTH_COLORS.hairline}`}
        sx={{
          [PHONE]: {
            paddingX: "22px",
            flexDirection: "column",
            alignItems: "stretch",
          },
        }}
      >
        <Text
          fontSize="13px"
          lineHeight="19.5px"
          color={AUTH_COLORS.textSubtle}
        >
          {canCopy
            ? "Paste into Claude Code, Cursor or Codex."
            : "You can copy it once your environment has an address."}
        </Text>
        <chakra.button
          type="button"
          disabled={!canCopy}
          onClick={onCopy}
          flex="none"
          height="44px"
          paddingX="24px"
          border={`1px solid ${AUTH_COLORS.line}`}
          borderRadius="999px"
          background={AUTH_COLORS.buttonBackground}
          color={AUTH_COLORS.white}
          fontFamily={AUTH_FONTS.display}
          fontSize="15px"
          transition="background-color 0.15s ease, border-color 0.15s ease"
          _focusVisible={FOCUS}
          sx={{
            "&:hover:not(:disabled)": {
              background: AUTH_COLORS.buttonBackgroundHover,
              borderColor: AUTH_COLORS.lineHover,
            },
            "&:disabled": { color: AUTH_COLORS.textFaint, cursor: "default" },
            ...NO_MOTION,
          }}
        >
          {isCopied ? "Copied" : "Copy prompt"}
        </chakra.button>
      </ModalFooter>
    </ModalContent>
  </Modal>
);
