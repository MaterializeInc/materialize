// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import {
  Button,
  Checkbox,
  FormControl,
  FormErrorMessage,
  FormHelperText,
  FormLabel,
  HStack,
  Input,
  ModalBody,
  ModalCloseButton,
  ModalContent,
  ModalFooter,
  ModalHeader,
  ModalOverlay,
  Text,
  useTheme,
  VStack,
} from "@chakra-ui/react";
import React, { PropsWithChildren } from "react";
import { useForm } from "react-hook-form";

import { ByocOidcProvider, ByocStack } from "~/api/cloudGlobalApi";
import Alert from "~/components/Alert";
import { Modal } from "~/components/Modal";
import { useToast } from "~/hooks/useToast";
import { MaterializeTheme } from "~/theme";

import {
  formToRequest,
  isEmailDomain,
  isHttpsUrl,
  isOidcProviderId,
  oidcProviderErrorMessage,
  OidcProviderFormState,
  parseEmailDomains,
  withProvider,
} from "./oidcProviderForm";
import { useSetByocStackOidcProviders } from "./queries";

const trim = (value: string) => value.trim();

const Field = ({
  label,
  error,
  help,
  isRequired,
  children,
}: PropsWithChildren<{
  label: string;
  error?: string;
  help?: string;
  isRequired?: boolean;
}>) => (
  <FormControl isInvalid={!!error} isRequired={isRequired}>
    <FormLabel fontSize="sm">{label}</FormLabel>
    {children}
    {error ? (
      <FormErrorMessage>{error}</FormErrorMessage>
    ) : (
      help && <FormHelperText>{help}</FormHelperText>
    )}
  </FormControl>
);

const OidcProviderForm = ({
  stack,
  provider,
  onClose,
}: {
  stack: ByocStack;
  provider?: ByocOidcProvider;
  onClose: () => void;
}) => {
  const { colors } = useTheme<MaterializeTheme>();
  const toast = useToast();
  const { register, handleSubmit, formState, watch } =
    useForm<OidcProviderFormState>({
      defaultValues: {
        id: provider?.id ?? "",
        label: provider?.label ?? "",
        issuerUrl: provider?.issuerUrl ?? "",
        clientId: provider?.clientId ?? "",
        clientSecret: "",
        allowedEmailDomains: provider?.allowedEmailDomains.join(", ") ?? "",
        groupPrefix: provider?.groupPrefix ?? "",
        requireEmailVerified: provider?.requireEmailVerified ?? true,
      },
      mode: "onTouched",
    });
  const { errors } = formState;
  const {
    mutate: setProviders,
    isPending,
    error,
  } = useSetByocStackOidcProviders();
  const isEditing = !!provider;
  const id = watch("id");

  // Callbacks passed to `mutate` don't run once this form unmounts, so a slow
  // save can't close a form opened after it.
  const handleSave = (state: OidcProviderFormState) =>
    setProviders(
      {
        name: stack.name,
        change: (providers) =>
          withProvider(providers, formToRequest(state, provider)),
      },
      {
        onSuccess: () => {
          toast({
            description: isEditing
              ? "Identity provider updated."
              : "Identity provider added.",
          });
          onClose();
        },
      },
    );

  return (
    <form onSubmit={handleSubmit(handleSave)}>
      <ModalHeader>
        {isEditing
          ? `Edit ${provider.label ?? provider.id}`
          : "Add identity provider"}
      </ModalHeader>
      <ModalCloseButton />
      <ModalBody>
        <VStack align="stretch" spacing={4} pb={2}>
          <Text textStyle="text-small" color={colors.foreground.secondary}>
            Create an OIDC app at your identity provider. Its redirect URI is
            the stack&apos;s sign-in address followed by{" "}
            <Text as="span" textStyle="monospace">
              /self-service/methods/oidc/callback/{id || "<id>"}
            </Text>
            . Get the sign-in address from your Materialize contact.
          </Text>
          <Field
            label="ID"
            isRequired
            error={errors.id?.message}
            help="Lowercase letters, digits and dashes. It's part of the redirect URI, so it can't change later."
          >
            <Input
              {...register("id", {
                required: "ID is required.",
                setValueAs: trim,
                validate: (value) => {
                  if (!isOidcProviderId(value)) {
                    return "Use lowercase letters, digits and dashes, starting and ending with a letter or digit.";
                  }
                  if (
                    !isEditing &&
                    stack.oidcProviders.some((p) => p.id === value)
                  ) {
                    return "This stack already has a provider with this ID.";
                  }
                  return true;
                },
              })}
              isDisabled={isEditing}
              size="sm"
              autoComplete="off"
            />
          </Field>
          <Field
            label="Name"
            error={errors.label?.message}
            help="The text of the sign-in button. Defaults to the ID."
          >
            <Input {...register("label", { setValueAs: trim })} size="sm" />
          </Field>
          <Field
            label="Issuer URL"
            isRequired
            error={errors.issuerUrl?.message}
          >
            <Input
              {...register("issuerUrl", {
                required: "Issuer URL is required.",
                setValueAs: trim,
                validate: (value) =>
                  isHttpsUrl(value) ||
                  "The issuer URL must start with https://.",
              })}
              placeholder="https://idp.example.com"
              size="sm"
            />
          </Field>
          <Field label="Client ID" isRequired error={errors.clientId?.message}>
            <Input
              {...register("clientId", {
                required: "Client ID is required.",
                setValueAs: trim,
              })}
              size="sm"
              autoComplete="off"
            />
          </Field>
          <Field
            label="Client secret"
            isRequired={!isEditing}
            error={errors.clientSecret?.message}
            help={
              isEditing
                ? "Leave empty to keep the current secret."
                : "Materialize stores it and never shows it again."
            }
          >
            <Input
              {...register("clientSecret", {
                required: isEditing ? false : "Client secret is required.",
              })}
              type="password"
              size="sm"
              autoComplete="new-password"
            />
          </Field>
          <Field
            label="Allowed email domains"
            isRequired
            error={errors.allowedEmailDomains?.message}
            help="Only people with an email address in these domains can sign in. Separate them with commas."
          >
            <Input
              {...register("allowedEmailDomains", {
                validate: (value) => {
                  const domains = parseEmailDomains(value);
                  if (domains.length === 0) {
                    return "Add at least one email domain.";
                  }
                  const invalid = domains.find(
                    (domain) => !isEmailDomain(domain),
                  );
                  return (
                    !invalid ||
                    `${invalid} isn't a lowercase domain like example.com.`
                  );
                },
              })}
              placeholder="example.com"
              size="sm"
            />
          </Field>
          <Field
            label="Group prefix"
            error={errors.groupPrefix?.message}
            help="Keep only the groups from your identity provider that start with this prefix."
          >
            <Input
              {...register("groupPrefix", { setValueAs: trim })}
              size="sm"
            />
          </Field>
          <Checkbox {...register("requireEmailVerified")}>
            <Text textStyle="text-ui-med">Require a verified email</Text>
          </Checkbox>
          <Text textStyle="text-small" color={colors.foreground.secondary}>
            Turn this off only for an identity provider that doesn&apos;t send
            whether the email is verified. The allowed email domains still
            apply.
          </Text>
          {error && (
            <Alert variant="error" message={oidcProviderErrorMessage(error)} />
          )}
        </VStack>
      </ModalBody>
      <ModalFooter>
        <HStack spacing={2}>
          <Button variant="secondary" size="sm" onClick={onClose}>
            Cancel
          </Button>
          <Button
            type="submit"
            variant="primary"
            size="sm"
            isLoading={isPending}
          >
            {isEditing ? "Save" : "Add provider"}
          </Button>
        </HStack>
      </ModalFooter>
    </form>
  );
};

/** Adds a provider, or edits `provider`. */
export const OidcProviderModal = ({
  stack,
  provider,
  isOpen,
  onClose,
}: {
  stack: ByocStack;
  provider?: ByocOidcProvider;
  isOpen: boolean;
  onClose: () => void;
}) => {
  const { shadows } = useTheme<MaterializeTheme>();
  return (
    <Modal isOpen={isOpen} onClose={onClose} size="lg">
      <ModalOverlay />
      <ModalContent shadow={shadows.level4}>
        <OidcProviderForm
          key={provider?.id ?? ""}
          stack={stack}
          provider={provider}
          onClose={onClose}
        />
      </ModalContent>
    </Modal>
  );
};
