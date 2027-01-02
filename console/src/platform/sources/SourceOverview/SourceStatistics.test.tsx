// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { screen } from "@testing-library/react";
import React from "react";

import { Source } from "~/api/materialize/source/sourceList";
import { useSourceStatistics } from "~/platform/sources/queries";
import { renderComponent } from "~/test/utils";

import { SourceStatistics } from "./SourceStatistics";

vi.mock("~/platform/sources/queries", async (importOriginal) => ({
  ...(await importOriginal<typeof import("~/platform/sources/queries")>()),
  useSourceStatistics: vi.fn(),
}));

const source: Source = {
  id: "u123",
  name: "test_source",
  size: null,
  type: "sql-server",
  isOwner: true,
  error: null,
  status: "running",
  schemaName: "public",
  databaseName: "materialize",
  snapshotCommitted: false,
  createdAt: new Date(),
  clusterId: "u1",
  clusterName: "test_cluster",
  connectionId: null,
  connectionName: null,
  kafkaTopic: null,
  webhookUrl: null,
};

const note = "No committed offset yet";

const mockStatistics = (snapshotComplete: boolean) => {
  const currentEndTime = new Date("2026-12-16T12:00:00Z");
  vi.mocked(useSourceStatistics).mockReturnValue({
    data: [],
    disconnect: vi.fn(),
    reset: vi.fn(),
    error: undefined,
    isError: false,
    snapshotComplete,
    resubscribing: false,
    currentStartTime: new Date(currentEndTime.getTime() - 60 * 60 * 1000),
    currentEndTime,
    paddedStartTime: new Date(currentEndTime.getTime() - 65 * 60 * 1000),
  });
};

describe("SourceStatistics", () => {
  it("doesn't explain the empty ingestion lag while the statistics load", async () => {
    mockStatistics(false);
    await renderComponent(
      <SourceStatistics source={source} timePeriodMinutes={60} />,
    );
    expect(await screen.findByText("Ingestion lag")).toBeVisible();
    expect(screen.queryByText(note)).not.toBeInTheDocument();
  });

  it("shows the current lag, even before the graph has loaded", async () => {
    mockStatistics(false);
    await renderComponent(
      <SourceStatistics
        source={source}
        timePeriodMinutes={60}
        currentOffsetDelta={7}
      />,
    );
    const unit = await screen.findByText("updates");
    expect(unit.parentElement).toHaveTextContent("7 updates");
    expect(screen.queryByText(note)).not.toBeInTheDocument();
  });

  it("says no offset is committed when the current lag is null", async () => {
    mockStatistics(false);
    await renderComponent(
      <SourceStatistics
        source={source}
        timePeriodMinutes={60}
        currentOffsetDelta={null}
      />,
    );
    expect(await screen.findByText(note)).toBeVisible();
  });

  it("says the lag is unavailable while the source is paused", async () => {
    mockStatistics(true);
    await renderComponent(
      <SourceStatistics
        source={{ ...source, status: "paused" }}
        timePeriodMinutes={60}
        currentOffsetDelta={null}
      />,
    );
    expect(await screen.findByText("Unavailable while paused")).toBeVisible();
    expect(screen.queryByText(note)).not.toBeInTheDocument();
  });

  it("says the lag is unavailable when the refresh failed and the graph is empty", async () => {
    mockStatistics(false);
    await renderComponent(
      <SourceStatistics
        source={source}
        timePeriodMinutes={60}
        currentLagUnavailable
      />,
    );
    expect(await screen.findByText("Lag unavailable")).toBeVisible();
    expect(screen.queryByText("updates")).not.toBeInTheDocument();
  });

  it("says no offset is committed once the statistics have loaded empty", async () => {
    mockStatistics(true);
    await renderComponent(
      <SourceStatistics source={source} timePeriodMinutes={60} />,
    );
    expect(await screen.findByText(note)).toBeVisible();
  });
});
