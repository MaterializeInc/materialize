// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { ModalContent, ModalOverlay, ModalProps } from "@chakra-ui/react";
import React from "react";

import { Modal } from "~/components/Modal";

/**
 * A modal sized for a form or wizard. It grows with its content up to the
 * viewport, and fills the screen below the `lg` breakpoint.
 *
 * Children must be a `ModalHeader`, `ModalBody` and `ModalFooter`, either
 * directly or inside an element with `display: contents`, so that only the
 * body scrolls.
 */
export const FormModal = ({ children, ...props }: ModalProps) => {
  return (
    <Modal
      scrollBehavior="inside"
      // A form holds unsaved input, which a stray click would discard.
      closeOnOverlayClick={false}
      closeOnEsc={false}
      autoFocus={false}
      {...props}
    >
      <ModalOverlay bg="blackAlpha.700" />
      <ModalContent
        maxWidth={{ base: "100vw", lg: "min(1100px, calc(100vw - 48px))" }}
        maxHeight={{ base: "100dvh", lg: "calc(100vh - 80px)" }}
        my={{ base: "0", lg: "10" }}
        overflow="hidden"
        display="flex"
        flexDirection="column"
      >
        {children}
      </ModalContent>
    </Modal>
  );
};
