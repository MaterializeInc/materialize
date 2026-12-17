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
  Card,
  HStack,
  Spinner,
  Text,
  useDisclosure,
  useTheme,
  VStack,
} from "@chakra-ui/react";
import React, { PropsWithChildren, useState } from "react";
import { Link, Navigate, useParams } from "react-router-dom";

import { hasEnvironmentWritePermission } from "~/api/auth";
import { ByocOidcProvider, ByocStack } from "~/api/cloudGlobalApi";
import Alert from "~/components/Alert";
import DangerActionModal from "~/components/DangerActionModal";
import ErrorBox from "~/components/ErrorBox";
import { LoadingContainer } from "~/components/LoadingContainer";
import { SupportButton } from "~/components/SupportLink";
import { useAuthUser } from "~/external-library-wrappers/frontegg";
import { useNow } from "~/hooks/useNow";
import { useToast } from "~/hooks/useToast";
import {
  MainContentContainer,
  PageBreadcrumbs,
  PageHeader,
  PageHeading,
} from "~/layouts/BaseLayout";
import { DetailItem } from "~/platform/connectors/AsideBox";
import { BYOC_PATH, byocStackGrantPath } from "~/platform/routeHelpers";
import { MaterializeTheme } from "~/theme";
import { capitalizeSentence } from "~/util";
import {
  formatDate,
  FRIENDLY_DATETIME_FORMAT_NO_SECONDS,
} from "~/utils/dateFormat";

import {
  ByocEnvironmentPillStatus,
  ByocEnvironmentStatusPill,
  ByocStackStatusPill,
} from "./ByocStatusPill";
import { changeProvider, oidcProviderErrorMessage } from "./oidcProviderForm";
import { OidcProviderModal } from "./OidcProviderModal";
import {
  useByocEnvironment,
  useByocStack,
  useCreateByocEnvironment,
  useSetByocStackOidcProviders,
} from "./queries";
import {
  ByocStackStatus,
  deriveByocEnvironmentStatus,
  deriveByocStackStatus,
  isStackNotFound,
  stackLoadErrorMessage,
  stackLocation,
  STATUS_CLOCK_MS,
} from "./setupStatus";

const IN_PROGRESS_STATUSES: ReadonlySet<ByocStackStatus> = new Set([
  "provisioning",
  "slow",
  "updating",
  "retrying",
]);

const SUPPORT_STATUSES: ReadonlySet<ByocStackStatus> = new Set([
  "slow",
  "retrying",
  "unknown",
]);

const Mono = ({ children }: PropsWithChildren) => (
  <Text as="span" textStyle="monospace">
    {children}
  </Text>
);

const Headline = ({
  title,
  children,
}: PropsWithChildren<{ title: string }>) => {
  const { colors } = useTheme<MaterializeTheme>();
  return (
    <VStack align="stretch" spacing={2}>
      <PageHeading>{title}</PageHeading>
      <Text
        textStyle="text-base"
        color={colors.foreground.secondary}
        maxW="820px"
      >
        {children}
      </Text>
    </VStack>
  );
};

const DeployingHeadline = ({
  stack,
  location,
}: {
  stack: ByocStack;
  location: React.ReactNode;
}) => {
  const { data: environment } = useByocEnvironment(stack.name);
  const environmentStatus =
    environment && deriveByocEnvironmentStatus(environment);
  let description: React.ReactNode;
  if (environmentStatus === "pending" || environmentStatus === "ready") {
    description = (
      <>
        Materialize is building the stack in {location}, then its environment
        inside it. Nothing else is needed from you.
      </>
    );
  } else if (environmentStatus === "notCreated") {
    description = (
      <>
        Materialize is building the stack in {location}. Create its environment
        below so it deploys once the stack is ready.
      </>
    );
  } else {
    // Until the environment query confirms an environment, promise nothing
    // about it.
    description = <>Materialize is building the stack in {location}.</>;
  }
  return <Headline title="Deploying your stack">{description}</Headline>;
};

const StackHeadline = ({
  stack,
  status,
}: {
  stack: ByocStack;
  status: ByocStackStatus;
}) => {
  const { noun, id } = stackLocation(stack);
  const location = (
    <>
      {noun} <Mono>{id}</Mono>
    </>
  );
  // A slow first deploy may also be retrying, and the retrying headline says
  // what to check.
  const headline =
    status === "slow" && stack.failureMessage ? "retrying" : status;
  switch (headline) {
    case "awaitingGrant":
      return (
        <Headline title="Finish setting up your stack">
          Materialize can&apos;t deploy the stack until you grant it access to{" "}
          {location}.
        </Headline>
      );
    case "provisioning":
    case "slow":
      return <DeployingHeadline stack={stack} location={location} />;
    case "updating":
      return (
        <Headline title="Updating your stack">
          Materialize is applying an update to the stack in {location}.
        </Headline>
      );
    case "retrying":
      return (
        <Headline title="Deployment is retrying">
          Materialize hit a problem deploying the stack in {location} and keeps
          retrying automatically. Check that the access grant is still applied
          in the {noun}. If the problem continues, contact support.
        </Headline>
      );
    case "ready":
      return (
        <Headline title="Your stack is live">
          Materialize deployed the stack in {location} and operates it for you.
        </Headline>
      );
    case "deleting":
      return (
        <Headline title="Deleting your stack">
          Materialize is removing the stack from {location}.
        </Headline>
      );
    case "unknown":
      return (
        <Headline title="Stack status unknown">
          The console can&apos;t tell what the stack in {location} is doing. If
          this continues, contact support.
        </Headline>
      );
  }
};

const StatusCard = ({
  title,
  pill,
  isInProgress,
  children,
}: PropsWithChildren<{
  title: string;
  pill: React.ReactNode;
  isInProgress?: boolean;
}>) => {
  const { colors } = useTheme<MaterializeTheme>();
  return (
    <Card
      as="section"
      aria-label={title}
      p={6}
      width="100%"
      borderRadius="md"
      border="1px"
      borderColor={colors.border.primary}
    >
      <VStack align="stretch" spacing={5}>
        <HStack spacing={2.5}>
          {isInProgress && (
            <Spinner size="sm" color={colors.accent.brightPurple} />
          )}
          <Text as="h2" textStyle="heading-sm" flex={1}>
            {title}
          </Text>
          {pill}
        </HStack>
        {children}
      </VStack>
    </Card>
  );
};

const CardNote = ({ children }: PropsWithChildren) => {
  const { colors } = useTheme<MaterializeTheme>();
  return (
    <Text textStyle="text-base" color={colors.foreground.secondary}>
      {children}
    </Text>
  );
};

const STACK_NOTES: Partial<Record<ByocStackStatus, string>> = {
  provisioning: "Deploying a stack takes about an hour.",
  slow: "This is taking longer than usual. Materialize keeps working on it.",
};

const StackCard = ({
  stack,
  status,
}: {
  stack: ByocStack;
  status: ByocStackStatus;
}) => {
  const { cloud, noun, id } = stackLocation(stack);
  return (
    <StatusCard
      title="Stack"
      pill={<ByocStackStatusPill status={status} />}
      isInProgress={IN_PROGRESS_STATUSES.has(status)}
    >
      <VStack align="stretch" spacing={2} width="100%">
        <DetailItem label="Cloud">
          {cloud} · {stack.region}
        </DetailItem>
        <DetailItem label={capitalizeSentence(noun, false)}>
          <Mono>{id}</Mono>
        </DetailItem>
        {stack.createdAt && (
          <DetailItem label="Created">
            {formatDate(
              new Date(stack.createdAt),
              FRIENDLY_DATETIME_FORMAT_NO_SECONDS,
            )}
          </DetailItem>
        )}
      </VStack>
      {STACK_NOTES[status] && <CardNote>{STACK_NOTES[status]}</CardNote>}
    </StatusCard>
  );
};

const ENVIRONMENT_NOTES: Record<ByocEnvironmentPillStatus, string> = {
  notCreated: "This stack has no environment yet.",
  queued:
    "Starts automatically once the stack is ready, then takes about 15 minutes.",
  pending: "Deploying the environment takes about 15 minutes.",
  ready:
    "Connection details appear here once networking for this stack is set up.",
  deleting: "Materialize is removing the environment.",
};

const EnvironmentCard = ({
  stack,
  stackStatus,
}: {
  stack: ByocStack;
  stackStatus: ByocStackStatus;
}) => {
  const toast = useToast();
  const { data: environment, isError } = useByocEnvironment(stack.name);
  const { mutateAsync: createEnvironment, isPending: isCreating } =
    useCreateByocEnvironment();

  const handleCreateEnvironment = async () => {
    try {
      await createEnvironment(stack.name);
    } catch {
      toast({
        status: "error",
        description: "The environment couldn't be created. Try again.",
      });
    }
  };

  if (isError) {
    return (
      <StatusCard title="Environment" pill={null}>
        <CardNote>There was an error loading the environment.</CardNote>
      </StatusCard>
    );
  }
  if (!environment) {
    return (
      <StatusCard title="Environment" pill={null}>
        <Spinner size="sm" />
      </StatusCard>
    );
  }

  const environmentStatus = deriveByocEnvironmentStatus(environment);
  // The stack-deployer starts an environment only once its stack is Ready.
  // The global API reports a BYOC environment as enabled as soon as its
  // assignment has any status, which happens before the stack's first
  // successful apply, so "enabled" means nothing until then.
  const stackHasApplied = stack.phase === "Ready" || !!stack.appliedCommit;
  const isQueued =
    (environmentStatus === "pending" && stackStatus !== "ready") ||
    (environmentStatus === "ready" && !stackHasApplied);
  const status: ByocEnvironmentPillStatus = isQueued
    ? "queued"
    : environmentStatus;
  return (
    <StatusCard
      title="Environment"
      pill={<ByocEnvironmentStatusPill status={status} />}
      isInProgress={status === "pending"}
    >
      <CardNote>{ENVIRONMENT_NOTES[status]}</CardNote>
      {status === "notCreated" && stackStatus !== "deleting" && (
        <Button
          variant="primary"
          size="sm"
          alignSelf="flex-start"
          isLoading={isCreating}
          onClick={handleCreateEnvironment}
        >
          Create environment
        </Button>
      )}
    </StatusCard>
  );
};

const OidcProviderRow = ({
  provider,
  canEdit,
  onEdit,
  onRemove,
}: {
  provider: ByocOidcProvider;
  canEdit: boolean;
  onEdit: () => void;
  onRemove: () => Promise<void>;
}) => {
  const { colors } = useTheme<MaterializeTheme>();
  const name = provider.label ?? provider.id;
  return (
    <HStack
      as="li"
      spacing={4}
      py={3}
      borderTop="1px"
      borderColor={colors.border.primary}
    >
      <VStack align="stretch" spacing={0.5} flex={1} minW={0}>
        <Text textStyle="text-ui-med">{name}</Text>
        <Text textStyle="text-small" color={colors.foreground.secondary}>
          <Mono>{provider.issuerUrl}</Mono> ·{" "}
          {provider.allowedEmailDomains.join(", ")}
        </Text>
      </VStack>
      {canEdit && (
        <>
          <Button
            variant="secondary"
            size="sm"
            onClick={onEdit}
            aria-label={`Edit ${name}`}
          >
            Edit
          </Button>
          <DangerActionModal
            title={`Remove ${name}`}
            actionText="Remove"
            aria-label={`Remove ${name}`}
            confirmText={provider.id}
            colorScheme="red"
            size="sm"
            variant="secondary"
            onConfirm={onRemove}
          >
            <Text textStyle="text-base">
              Materialize will delete the stored client secret. People can no
              longer sign in with {name} once the stack applies the change.
            </Text>
          </DangerActionModal>
        </>
      )}
    </HStack>
  );
};

const SignInCard = ({ stack }: { stack: ByocStack }) => {
  const canEdit = hasEnvironmentWritePermission(useAuthUser());
  const toast = useToast();
  const { isOpen, onOpen, onClose } = useDisclosure();
  const [editing, setEditing] = useState<ByocOidcProvider>();
  const { mutateAsync: setProviders } = useSetByocStackOidcProviders(
    stack.name,
  );
  const providers = stack.oidcProviders;
  if (!providers) return null;

  const openForm = (provider?: ByocOidcProvider) => {
    setEditing(provider);
    onOpen();
  };

  const removeProvider = async (provider: ByocOidcProvider) => {
    try {
      await setProviders((current) =>
        changeProvider(current, { action: "remove", original: provider }),
      );
      toast({
        description: `${provider.label ?? provider.id} will be removed when the stack applies the change.`,
      });
    } catch (error) {
      toast({ status: "error", description: oidcProviderErrorMessage(error) });
    }
  };

  return (
    <StatusCard title="Single sign-on" pill={null}>
      <CardNote>
        {providers.length === 0
          ? "No identity providers configured."
          : "Changes to sign-in take effect after the stack applies them."}
      </CardNote>
      {providers.length > 0 && (
        <VStack as="ul" align="stretch" spacing={0} listStyleType="none">
          {providers.map((provider) => (
            <OidcProviderRow
              key={provider.id}
              provider={provider}
              canEdit={canEdit}
              onEdit={() => openForm(provider)}
              onRemove={() => removeProvider(provider)}
            />
          ))}
        </VStack>
      )}
      {canEdit && (
        <>
          <Button
            variant="secondary"
            size="sm"
            alignSelf="flex-start"
            onClick={() => openForm()}
          >
            Add identity provider
          </Button>
          <OidcProviderModal
            stack={stack}
            provider={editing}
            isOpen={isOpen}
            onClose={onClose}
          />
        </>
      )}
    </StatusCard>
  );
};

const StackProgress = ({
  stack,
  status,
}: {
  stack: ByocStack;
  status: ByocStackStatus;
}) => {
  const { cloud, noun } = stackLocation(stack);
  if (status === "awaitingGrant") {
    return (
      <VStack align="stretch" spacing={6}>
        <StackHeadline stack={stack} status={status} />
        <Button
          as={Link}
          to={byocStackGrantPath(stack.name)}
          variant="primary"
          size="sm"
          alignSelf="flex-start"
        >
          Continue setup
        </Button>
      </VStack>
    );
  }
  return (
    <VStack align="stretch" spacing={6}>
      <StackHeadline stack={stack} status={status} />
      <StackCard stack={stack} status={status} />
      <EnvironmentCard stack={stack} stackStatus={status} />
      {status !== "deleting" && <SignInCard stack={stack} />}
      {IN_PROGRESS_STATUSES.has(status) && (
        <Alert
          variant="info"
          label="Safe to close this page"
          message={`Deployment continues in your ${cloud} ${noun}. Come back here any time for its live status.`}
          maxW="640px"
        />
      )}
      {SUPPORT_STATUSES.has(status) && (
        <SupportButton alignSelf="flex-start">Contact support</SupportButton>
      )}
    </VStack>
  );
};

const ByocStackDetailContent = ({ stackName }: { stackName: string }) => {
  const { data, isPending, error } = useByocStack(stackName);
  // React Query keeps the last stack when a refetch fails, so a stack deleted
  // while the page is open would otherwise stay on screen.
  const stack = isStackNotFound(error) ? undefined : data;
  const now = useNow(STATUS_CLOCK_MS);

  let body: React.ReactNode;
  if (isPending) {
    body = <LoadingContainer />;
  } else if (!stack) {
    body = <ErrorBox message={stackLoadErrorMessage(error)} />;
  } else {
    body = (
      <StackProgress
        stack={stack}
        status={deriveByocStackStatus(stack, new Date(now))}
      />
    );
  }

  return (
    <>
      <PageHeader variant="compact" boxProps={{ mb: 0 }}>
        <PageBreadcrumbs
          crumbs={[
            { title: "Bring Your Own Cloud", href: BYOC_PATH },
            { title: stack?.displayName ?? stackName },
          ]}
        />
      </PageHeader>
      <MainContentContainer>{body}</MainContentContainer>
    </>
  );
};

/** A BYOC stack's deployment progress, then its details once it's live. */
export const ByocStackDetail = () => {
  const { stackName } = useParams();
  if (!stackName) return <Navigate to={BYOC_PATH} replace />;
  return <ByocStackDetailContent stackName={stackName} />;
};
