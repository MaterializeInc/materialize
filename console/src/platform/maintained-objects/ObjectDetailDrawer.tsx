// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { Center, Spinner } from "@chakra-ui/react";
import React from "react";
import { useNavigate, useOutletContext, useParams } from "react-router-dom";

import { SideDrawer } from "~/components/SideDrawer";
import {
  EmptyListHeader,
  EmptyListHeaderContents,
  EmptyListWrapper,
} from "~/layouts/listPageComponents";
import { useAllObjects } from "~/store/allObjects";

import { MaintainedObjectsOutletContext } from "./MaintainedObjectsLayout";
import { ObjectDetailPanel } from "./ObjectDetailPanel";
import { ObjectJourneyBreadcrumb } from "./ObjectJourneyBreadcrumb";

const UNLISTED_MESSAGES = {
  untracked: {
    title: "This page doesn't track this object",
    helpText:
      "It tracks objects Materialize keeps up to date: the sources, materialized views, indexes, sinks, and source-fed tables you create.",
  },
  missing: {
    title: "Object not found",
    helpText: "It may have been dropped, or the link may be wrong.",
  },
};

/** Why an object this page does not list has no drawer, for a link that names one. */
const UnlistedState = ({ objectId }: { objectId: string | undefined }) => {
  const { data: allObjects } = useAllObjects();
  const object = allObjects.find((o) => o.id === objectId);
  const reason = object ? "untracked" : "missing";
  return (
    <EmptyListWrapper>
      <EmptyListHeader>
        <EmptyListHeaderContents {...UNLISTED_MESSAGES[reason]} />
      </EmptyListHeader>
    </EmptyListWrapper>
  );
};

export const ObjectDetailDrawer = () => {
  const { objectId } = useParams<{ objectId: string }>();
  const navigate = useNavigate();
  const {
    data,
    isLoading,
    hydrationReady,
    isError,
    lookbackMinutes,
    setLookbackMinutes,
  } = useOutletContext<MaintainedObjectsOutletContext>();

  const item = data.find((o) => o.id === objectId) ?? null;

  const handleClose = () => navigate("..", { relative: "path" });

  return (
    <SideDrawer
      isOpen
      onClose={handleClose}
      title={
        item ? (
          <ObjectJourneyBreadcrumb
            currentId={item.id}
            currentName={item.name}
          />
        ) : undefined
      }
      width="66%"
      trapFocus={false}
    >
      {item ? (
        <ObjectDetailPanel
          item={item}
          lookbackMinutes={lookbackMinutes}
          setLookbackMinutes={setLookbackMinutes}
        />
      ) : (
        <Center py={10}>
          {/* A source-fed table is only listed once the hydration snapshot
              names its source. */}
          {isLoading || (!hydrationReady && !isError) ? (
            <Spinner data-testid="loading-spinner" />
          ) : isError ? null : (
            <UnlistedState objectId={objectId} />
          )}
        </Center>
      )}
    </SideDrawer>
  );
};

export default ObjectDetailDrawer;
