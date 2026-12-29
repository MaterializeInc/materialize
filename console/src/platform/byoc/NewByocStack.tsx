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
  HStack,
  Input,
  ListItem,
  ModalBody,
  ModalContent,
  Switch,
  UnorderedList,
  useSteps,
} from "@chakra-ui/react";
import React, { useState } from "react";
import { useController, UseFormReturn } from "react-hook-form";
import { useNavigate, useSearchParams } from "react-router-dom";

import Alert from "~/components/Alert";
import { CodeBlock } from "~/components/copyableComponents";
import {
  FormBottomBar,
  FormContainer,
  FormSection,
  FormTopBar,
  LabeledInput,
  WizardStep,
} from "~/components/formComponentsV2";
import { Modal } from "~/components/Modal";
import SearchableSelect, {
  SelectOption,
} from "~/components/SearchableSelect/SearchableSelect";
import { BYOC_PATH } from "~/platform/routeHelpers";

import { ByocGrantFlow } from "./ByocGrantFlow";
import {
  buildCreateStackRequest,
  createStackErrorMessage,
  GCP_PROJECT_ID_REGEX,
  NAME_PREFIX_REGEX,
  NetworkRangeField,
  networkRangeRules,
  NewByocStackFormState,
  useNewByocStackForm,
} from "./newStackForm";
import { useCreateByocStack } from "./queries";

const STEPS: WizardStep[] = [
  { id: "prerequisites", label: "Prerequisites" },
  { id: "configure", label: "Configure stack" },
  { id: "grant", label: "Grant access" },
];

// NOTE: copied from the GCP grant module's README in the cloud repo, which
// owns the list. Keep the two in sync until cloud serves setup parameters.
const ENABLE_APIS_COMMAND = `gcloud services enable \\
  compute.googleapis.com container.googleapis.com \\
  sqladmin.googleapis.com servicenetworking.googleapis.com \\
  storage.googleapis.com iam.googleapis.com \\
  iamcredentials.googleapis.com sts.googleapis.com \\
  cloudresourcemanager.googleapis.com \\
  pubsub.googleapis.com \\
  --project <project-id>`;

// NOTE: GCP's public regions, from its "Regions and zones" page in December
// 2026. Cloud accepts any region and doesn't serve the ones a stack supports,
// so add new GCP regions here until it does.
const GCP_REGIONS: SelectOption[] = [
  { id: "africa-south1", name: "africa-south1 (Johannesburg, South Africa)" },
  { id: "asia-east1", name: "asia-east1 (Changhua County, Taiwan)" },
  { id: "asia-east2", name: "asia-east2 (Hong Kong)" },
  { id: "asia-northeast1", name: "asia-northeast1 (Tokyo, Japan)" },
  { id: "asia-northeast2", name: "asia-northeast2 (Osaka, Japan)" },
  { id: "asia-northeast3", name: "asia-northeast3 (Seoul, South Korea)" },
  { id: "asia-south1", name: "asia-south1 (Mumbai, India)" },
  { id: "asia-south2", name: "asia-south2 (Delhi, India)" },
  { id: "asia-southeast1", name: "asia-southeast1 (Jurong West, Singapore)" },
  { id: "asia-southeast2", name: "asia-southeast2 (Jakarta, Indonesia)" },
  { id: "asia-southeast3", name: "asia-southeast3 (Bangkok, Thailand)" },
  {
    id: "australia-southeast1",
    name: "australia-southeast1 (Sydney, Australia)",
  },
  {
    id: "australia-southeast2",
    name: "australia-southeast2 (Melbourne, Australia)",
  },
  { id: "europe-central2", name: "europe-central2 (Warsaw, Poland)" },
  { id: "europe-north1", name: "europe-north1 (Hamina, Finland)" },
  { id: "europe-north2", name: "europe-north2 (Stockholm, Sweden)" },
  { id: "europe-southwest1", name: "europe-southwest1 (Madrid, Spain)" },
  { id: "europe-west1", name: "europe-west1 (St. Ghislain, Belgium)" },
  { id: "europe-west2", name: "europe-west2 (London, England)" },
  { id: "europe-west3", name: "europe-west3 (Frankfurt, Germany)" },
  { id: "europe-west4", name: "europe-west4 (Eemshaven, Netherlands)" },
  { id: "europe-west6", name: "europe-west6 (Zurich, Switzerland)" },
  { id: "europe-west8", name: "europe-west8 (Milan, Italy)" },
  { id: "europe-west9", name: "europe-west9 (Paris, France)" },
  { id: "europe-west10", name: "europe-west10 (Berlin, Germany)" },
  { id: "europe-west12", name: "europe-west12 (Turin, Italy)" },
  { id: "me-central1", name: "me-central1 (Doha, Qatar)" },
  { id: "me-central2", name: "me-central2 (Dammam, Saudi Arabia)" },
  { id: "me-west1", name: "me-west1 (Tel Aviv, Israel)" },
  {
    id: "northamerica-northeast1",
    name: "northamerica-northeast1 (Montréal, Québec)",
  },
  {
    id: "northamerica-northeast2",
    name: "northamerica-northeast2 (Toronto, Ontario)",
  },
  {
    id: "northamerica-south1",
    name: "northamerica-south1 (Queretaro, Mexico)",
  },
  {
    id: "southamerica-east1",
    name: "southamerica-east1 (Osasco, São Paulo, Brazil)",
  },
  { id: "southamerica-west1", name: "southamerica-west1 (Santiago, Chile)" },
  { id: "us-central1", name: "us-central1 (Council Bluffs, Iowa)" },
  { id: "us-east1", name: "us-east1 (Moncks Corner, South Carolina)" },
  { id: "us-east4", name: "us-east4 (Ashburn, Virginia)" },
  { id: "us-east5", name: "us-east5 (Columbus, Ohio)" },
  { id: "us-south1", name: "us-south1 (Dallas, Texas)" },
  { id: "us-west1", name: "us-west1 (The Dalles, Oregon)" },
  { id: "us-west2", name: "us-west2 (Los Angeles, California)" },
  { id: "us-west3", name: "us-west3 (Salt Lake City, Utah)" },
  { id: "us-west4", name: "us-west4 (Las Vegas, Nevada)" },
];

type FormProp = { form: UseFormReturn<NewByocStackFormState> };

const NETWORK_RANGE_INPUTS: {
  field: NetworkRangeField;
  label: string;
  message: string;
}[] = [
  {
    field: "subnetCidr",
    label: "Subnet range",
    message: "Primary range of the stack's regional subnet.",
  },
  {
    field: "podsCidr",
    label: "Pods range",
    message: "Secondary range for Kubernetes pods.",
  },
  {
    field: "servicesCidr",
    label: "Services range",
    message: "Secondary range for Kubernetes services.",
  },
];

const PrerequisitesStep = () => (
  <FormContainer>
    <FormSection
      caption="Before you start"
      title="Prepare a GCP project"
      description="Materialize deploys the stack into a GCP project you own. Set the project up before you continue."
    >
      <UnorderedList spacing={3}>
        <ListItem>
          A dedicated, empty project. The project is the stack&apos;s security
          boundary, so it must contain nothing else.
        </ListItem>
        <ListItem>
          Project Owner on the project, plus <code>roles/iam.denyAdmin</code>{" "}
          and <code>roles/iam.principalAccessBoundaryAdmin</code> on the GCP
          organization. Project Owner doesn&apos;t include those two.
        </ListItem>
        <ListItem>
          Quota in the region for the stack&apos;s machine types, local SSDs and
          IP addresses.
        </ListItem>
        <ListItem>These APIs enabled in the project:</ListItem>
      </UnorderedList>
      <CodeBlock title="Enable the APIs" contents={ENABLE_APIS_COMMAND} />
    </FormSection>
  </FormContainer>
);

const NameSection = ({ form }: FormProp) => {
  const { formState, register } = form;
  return (
    <FormSection
      caption="Step 1"
      title="Name your stack"
      description="Nothing is deployed in your project until you grant access in the next step."
    >
      <FormControl isInvalid={!!formState.errors.displayName} isRequired>
        <LabeledInput
          label="Display name"
          message="How the stack appears in the console."
          error={formState.errors.displayName?.message}
        >
          <Input
            {...register("displayName", {
              validate: (value) =>
                value.trim() !== "" || "Display name is required.",
            })}
            placeholder="Analytics"
            variant={formState.errors.displayName ? "error" : "default"}
            autoFocus
          />
        </LabeledInput>
      </FormControl>
      <FormControl isInvalid={!!formState.errors.namePrefix} isRequired>
        <LabeledInput
          label="Name prefix"
          message="Starts the name of every resource the stack creates in your project."
          error={formState.errors.namePrefix?.message}
        >
          <Input
            {...register("namePrefix", {
              required: "Name prefix is required.",
              pattern: {
                value: NAME_PREFIX_REGEX,
                message:
                  "Use 2 to 15 lowercase letters, digits or dashes, starting with a letter and ending with a letter or digit.",
              },
            })}
            placeholder="analytics"
            variant={formState.errors.namePrefix ? "error" : "default"}
          />
        </LabeledInput>
      </FormControl>
    </FormSection>
  );
};

const LocationSection = ({ form }: FormProp) => {
  const { control, formState, register } = form;
  const { field: regionField } = useController({
    control,
    name: "region",
    rules: { required: "Region is required." },
  });
  return (
    <FormSection caption="Step 2" title="Choose where it runs">
      <FormControl isInvalid={!!formState.errors.projectId} isRequired>
        <LabeledInput
          label="GCP project ID"
          message="The dedicated project you prepared."
          error={formState.errors.projectId?.message}
        >
          <Input
            {...register("projectId", {
              required: "Project ID is required.",
              pattern: {
                value: GCP_PROJECT_ID_REGEX,
                message:
                  "Enter the project ID, not its name or number: 6 to 30 lowercase letters, digits or dashes.",
              },
            })}
            placeholder="analytics-byoc"
            variant={formState.errors.projectId ? "error" : "default"}
          />
        </LabeledInput>
      </FormControl>
      <FormControl isInvalid={!!formState.errors.region} isRequired>
        <LabeledInput
          label="Region"
          message="The GCP region to deploy the stack in."
          error={formState.errors.region?.message}
        >
          <SearchableSelect
            ariaLabel="Select region"
            placeholder="Select one"
            ref={regionField.ref}
            name={regionField.name}
            value={
              GCP_REGIONS.find(({ id }) => id === regionField.value) ?? null
            }
            onChange={(option) => regionField.onChange(option?.id ?? "")}
            onBlur={regionField.onBlur}
            options={GCP_REGIONS}
            variant={formState.errors.region ? "error" : "default"}
          />
        </LabeledInput>
      </FormControl>
    </FormSection>
  );
};

const NetworkSection = ({ form }: FormProp) => {
  const { formState, register, watch } = form;
  const customNetworkRanges = watch("customNetworkRanges");
  // Every range revalidates the others as it changes, so hold back a range's
  // error until the user has visited it.
  const rangeError = (field: NetworkRangeField) =>
    formState.touchedFields[field]
      ? formState.errors[field]?.message
      : undefined;
  return (
    <FormSection
      caption="Step 3"
      title="Network ranges"
      description="Materialize chooses the stack's network ranges unless you set them. Set them only if you'll connect this network to your other networks and need to avoid their ranges."
    >
      <FormControl>
        <HStack>
          <LabeledInput label="Custom network ranges" inputBoxProps={{ mt: 0 }}>
            <Switch {...register("customNetworkRanges")} />
          </LabeledInput>
        </HStack>
      </FormControl>
      {customNetworkRanges && (
        <>
          <Alert
            variant="warning"
            showLabel={false}
            message="These ranges are hard to change after the stack is created."
          />
          {NETWORK_RANGE_INPUTS.map(({ field, label, message }) => (
            <FormControl key={field} isInvalid={!!rangeError(field)} isRequired>
              <LabeledInput
                label={label}
                message={message}
                error={rangeError(field)}
              >
                <Input
                  {...register(field, networkRangeRules(field))}
                  variant={rangeError(field) ? "error" : "default"}
                />
              </LabeledInput>
            </FormControl>
          ))}
        </>
      )}
    </FormSection>
  );
};

const ConfigureStep = ({
  form,
  generalFormError,
}: FormProp & { generalFormError?: string }) => (
  <FormContainer>
    <NameSection form={form} />
    <LocationSection form={form} />
    <NetworkSection form={form} />
    {generalFormError && (
      <Alert variant="error" minWidth="100%" message={generalFormError} />
    )}
  </FormContainer>
);

const CreateStackFlow = ({
  onCreate,
}: {
  onCreate: (stackName: string) => void;
}) => {
  const wizardSteps = useSteps({ index: 0, count: STEPS.length });
  const form = useNewByocStackForm();
  const { mutateAsync: createStack, isPending } = useCreateByocStack();
  const [generalFormError, setGeneralFormError] = useState<string>();
  const isConfigureStep = wizardSteps.activeStep === 1;

  const handleCreate = async (state: NewByocStackFormState) => {
    setGeneralFormError(undefined);
    try {
      const stack = await createStack(buildCreateStackRequest(state));
      onCreate(stack.name);
    } catch (error) {
      setGeneralFormError(createStackErrorMessage(error));
    }
  };

  return (
    <chakra.form display="contents" onSubmit={form.handleSubmit(handleCreate)}>
      <FormTopBar title="New stack" steps={STEPS} {...wizardSteps} />
      <ModalBody>
        {isConfigureStep ? (
          <ConfigureStep form={form} generalFormError={generalFormError} />
        ) : (
          <PrerequisitesStep />
        )}
      </ModalBody>
      <FormBottomBar
        steps={STEPS}
        isPending={isPending}
        isValid={isConfigureStep ? form.formState.isValid : true}
        submitMessage="Create stack"
        advanceType={isConfigureStep ? "submit" : "button"}
        {...wizardSteps}
      />
    </chakra.form>
  );
};

/**
 * Like Create Source's `connectionId`, the `stack` search parameter carries
 * the created stack to the grant step, so a reload or the stack list's
 * "Continue setup" link resumes there.
 */
const NewByocStackContent = () => {
  const [searchParams, setSearchParams] = useSearchParams();
  const stackName = searchParams.get("stack");
  return stackName ? (
    <ByocGrantFlow stackName={stackName} steps={STEPS} />
  ) : (
    <CreateStackFlow
      // Replace, so browser Back can't return to a form that creates another
      // stack.
      onCreate={(name) => setSearchParams({ stack: name }, { replace: true })}
    />
  );
};

export const NewByocStack = () => {
  const navigate = useNavigate();
  return (
    <Modal
      isOpen
      onClose={() => navigate(BYOC_PATH)}
      size="full"
      closeOnEsc={false}
      scrollBehavior="inside"
    >
      <ModalContent>
        <NewByocStackContent />
      </ModalContent>
    </Modal>
  );
};
