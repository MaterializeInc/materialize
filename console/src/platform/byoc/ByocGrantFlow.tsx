// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import {
  chakra,
  FormControl,
  Input,
  ModalBody,
  useSteps,
} from "@chakra-ui/react";
import React, { useState } from "react";
import { UseFormReturn } from "react-hook-form";
import { useNavigate } from "react-router-dom";

import { ByocStack } from "~/api/cloudGlobalApi";
import Alert from "~/components/Alert";
import { CopyableBox } from "~/components/copyableComponents";
import {
  FormBottomBar,
  FormContainer,
  FormSection,
  FormTopBar,
  LabeledInput,
  WizardStep,
} from "~/components/formComponentsV2";
import { LoadingContainer } from "~/components/LoadingContainer";
import { useToast } from "~/hooks/useToast";
import { BYOC_PATH, byocStackPath } from "~/platform/routeHelpers";

import {
  buildGrantSnippet,
  grantErrorMessage,
  GrantFormState,
  isDeployerServiceAccount,
  isGcpOrganizationId,
  isWorkloadIdentityProvider,
  useGrantForm,
} from "./grantForm";
import {
  useByocStack,
  useCreateByocEnvironment,
  useGrantByocStack,
} from "./queries";
import { deriveByocStackStatus, stackLoadErrorMessage } from "./setupStatus";

const GrantStep = ({
  stack,
  projectId,
  form,
  generalFormError,
}: {
  stack: ByocStack;
  projectId: string;
  form: UseFormReturn<GrantFormState>;
  generalFormError?: string;
}) => {
  const { formState, register, watch } = form;
  return (
    <FormContainer>
      <FormSection
        caption="Step 1"
        title="Apply the access grant"
        description="Apply this Terraform module in the stack's project. It lets Materialize's stack deployer, and nothing else, manage this stack's resources."
      >
        <Alert
          variant="info"
          showLabel={false}
          message="Get the module source and Materialize's OIDC issuer URL from your Materialize contact. The console can't show them yet."
        />
        <FormControl isInvalid={!!formState.errors.organizationId}>
          <LabeledInput
            label="GCP organization ID"
            message="The numeric ID of the organization that owns the project. It fills in the module below."
            error={formState.errors.organizationId?.message}
          >
            <Input
              {...register("organizationId", {
                setValueAs: (value: string) => value.trim(),
                validate: (value) =>
                  value === "" ||
                  isGcpOrganizationId(value) ||
                  "Enter the organization's numeric ID.",
              })}
              variant={formState.errors.organizationId ? "error" : "default"}
            />
          </LabeledInput>
        </FormControl>
        <CopyableBox
          contents={buildGrantSnippet(
            stack,
            projectId,
            watch("organizationId"),
          )}
          wrap
        />
      </FormSection>
      <FormSection
        caption="Step 2"
        title="Paste the module's outputs"
        description="After the module applies, run terraform output and paste its two values."
      >
        <FormControl
          isInvalid={!!formState.errors.deployerServiceAccountEmail}
          isRequired
        >
          <LabeledInput
            label="Deployer service account"
            message="The deployer_service_account_email output."
            error={formState.errors.deployerServiceAccountEmail?.message}
          >
            <Input
              {...register("deployerServiceAccountEmail", {
                required: "Deployer service account is required.",
                setValueAs: (value: string) => value.trim(),
                validate: (value) =>
                  isDeployerServiceAccount(value, projectId) ||
                  `Paste the deployer_service_account_email output. It's a service account in project ${projectId}.`,
              })}
              variant={
                formState.errors.deployerServiceAccountEmail
                  ? "error"
                  : "default"
              }
            />
          </LabeledInput>
        </FormControl>
        <FormControl
          isInvalid={!!formState.errors.workloadIdentityProvider}
          isRequired
        >
          <LabeledInput
            label="Workload identity provider"
            message="The workload_identity_provider output."
            error={formState.errors.workloadIdentityProvider?.message}
          >
            <Input
              {...register("workloadIdentityProvider", {
                required: "Workload identity provider is required.",
                setValueAs: (value: string) => value.trim(),
                validate: (value) =>
                  isWorkloadIdentityProvider(value) ||
                  "Paste the full workload_identity_provider output, starting with projects/, not the provider's short name.",
              })}
              variant={
                formState.errors.workloadIdentityProvider ? "error" : "default"
              }
            />
          </LabeledInput>
        </FormControl>
      </FormSection>
      {generalFormError && (
        <Alert variant="error" minWidth="100%" message={generalFormError} />
      )}
    </FormContainer>
  );
};

export interface ByocGrantFlowProps {
  stackName: string;
  steps: WizardStep[];
}

/** The wizard's grant step, for a stack that was created earlier. */
export const ByocGrantFlow = ({ stackName, steps }: ByocGrantFlowProps) => {
  const navigate = useNavigate();
  const toast = useToast();
  const wizardSteps = useSteps({
    index: steps.length - 1,
    count: steps.length,
  });
  const form = useGrantForm();
  const {
    data: stack,
    isPending: isLoading,
    error: loadError,
  } = useByocStack(stackName);
  const {
    mutateAsync: grantStack,
    isPending: isGranting,
    isSuccess: isGranted,
  } = useGrantByocStack();
  const { mutateAsync: createEnvironment, isPending: isCreatingEnvironment } =
    useCreateByocEnvironment();
  const [generalFormError, setGeneralFormError] = useState<string>();
  const projectId =
    stack && "gcp" in stack.cloud ? stack.cloud.gcp.projectId : undefined;
  const isAwaitingGrant =
    !!stack && deriveByocStackStatus(stack, new Date()) === "awaitingGrant";
  // A grant caches the stack as no longer awaiting one, so the form stays up
  // until the flow leaves this page.
  const showsGrantForm = isAwaitingGrant || isGranted;

  const handleGrant = async (state: GrantFormState) => {
    setGeneralFormError(undefined);
    try {
      await grantStack({
        name: stackName,
        grant: {
          deployerServiceAccountEmail: state.deployerServiceAccountEmail,
          workloadIdentityProvider: state.workloadIdentityProvider,
        },
      });
    } catch (error) {
      setGeneralFormError(grantErrorMessage(error));
      return;
    }
    // The grant is in place, so a failure here still moves on: the stack's
    // page offers to create a missing environment.
    try {
      await createEnvironment(stackName);
      toast({
        description: "Access granted. Materialize is deploying your stack.",
      });
    } catch {
      toast({
        status: "error",
        description:
          "Access was granted, but the stack's environment couldn't be created. Create it from the stack's page.",
      });
    }
    navigate(byocStackPath(stackName));
  };

  let body: React.ReactNode;
  if (isLoading) {
    body = <LoadingContainer />;
  } else if (!stack) {
    body = (
      <FormContainer>
        <Alert
          variant="error"
          minWidth="100%"
          message={stackLoadErrorMessage(loadError)}
        />
      </FormContainer>
    );
  } else if (!projectId) {
    body = (
      <FormContainer>
        <Alert
          variant="error"
          minWidth="100%"
          message="We couldn't find a GCP stack to set up."
        />
      </FormContainer>
    );
  } else if (!showsGrantForm) {
    body = (
      <FormContainer>
        <Alert
          variant="info"
          minWidth="100%"
          message="This stack isn't waiting for an access grant."
        />
      </FormContainer>
    );
  } else {
    body = (
      <GrantStep
        stack={stack}
        projectId={projectId}
        form={form}
        generalFormError={generalFormError}
      />
    );
  }

  return (
    <chakra.form display="contents" onSubmit={form.handleSubmit(handleGrant)}>
      <FormTopBar title="New stack" steps={steps} {...wizardSteps} />
      <ModalBody>{body}</ModalBody>
      <FormBottomBar
        steps={steps}
        isPending={isGranting || isCreatingEnvironment}
        isValid={isAwaitingGrant && form.formState.isValid}
        submitMessage="Grant access"
        advanceType="submit"
        {...wizardSteps}
        // The stack exists by now, so going back would create another one.
        goToPrevious={() => navigate(BYOC_PATH)}
      />
    </chakra.form>
  );
};
