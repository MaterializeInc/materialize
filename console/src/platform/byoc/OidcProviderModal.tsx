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
  changeProvider,
  isEmailDomain,
  isHttpsUrl,
  isOidcProviderId,
  oidcProviderErrorMessage,
  OidcProviderFormState,
  parseEmailDomains,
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
  } = useSetByocStackOidcProviders(stack.name);
  const isEditing = !!provider;
  const id = watch("id");

  // Callbacks passed to `mutate` don't run once this form unmounts, so a slow
  // save can't close a form opened after it.
  const handleSave = (state: OidcProviderFormState) =>
    setProviders(
      (providers) =>
        changeProvider(providers, {
          action: "save",
          form: state,
          original: provider,
        }),
      {
        onSuccess: () => {
          toast({
            description:
              "Identity provider saved. Changes take effect after the stack applies them.",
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
            Ask your Materialize contact for the stack&apos;s public Kratos base
            URL, including any path such as /kratos. To register the redirect
            URI at your identity provider, append{" "}
            <Text as="span" textStyle="monospace">
              /self-service/methods/oidc/callback/{id || "<id>"}
            </Text>
            .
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
                    stack.oidcProviders?.some((p) => p.id === value)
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
                  isHttpsUrl(value) || "Enter a valid HTTPS issuer URL.",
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
                ? "Leave empty to keep the current secret. Secret-only changes take effect after the next hourly apply. Keep the old secret active until then."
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
            help="Keep only groups starting with this exact prefix, including spaces."
          >
            <Input {...register("groupPrefix")} size="sm" />
          </Field>
          <Text textStyle="text-small" color={colors.foreground.secondary}>
            {provider?.scope?.length === 0
              ? "No scopes requested."
              : `Requested scopes are ${provider?.scope?.join(", ") ?? "openid, email, profile"}.`}{" "}
            Group filtering requires a groups claim from your provider.
            {provider?.allowedGroups &&
              (provider.allowedGroups.length
                ? ` Allowed groups are ${provider.allowedGroups.join(", ")}.`
                : " No groups are allowed.")}{" "}
            Contact support to change scopes or the group allowlist.
          </Text>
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
