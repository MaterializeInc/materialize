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

import { renderComponent } from "~/test/utils";

import {
  ConnectorStatisticsGraph,
  ConnectorStatisticsGraphProps,
} from "./ConnectorStatisticsGraph";

type DataPoint = { timestamp: number; lag: number | null };

const endTime = new Date("2026-12-16T12:00:00Z");
const startTime = new Date(endTime.getTime() - 60 * 60 * 1000);
const note = "No committed offset yet";

const renderGraph = (
  props: Partial<ConnectorStatisticsGraphProps<DataPoint>>,
) =>
  renderComponent(
    <ConnectorStatisticsGraph<DataPoint>
      bucketSizeMs={60_000}
      startTime={startTime}
      endTime={endTime}
      currentValueKey="lag"
      data={[]}
      lines={[{ key: "lag", color: "red" }]}
      title="Ingestion lag"
      unitLabel={(value) => (value === 1 ? "update" : "updates")}
      {...props}
    />,
  );

describe("ConnectorStatisticsGraph", () => {
  it("shows the note instead of a value when there is no data", async () => {
    await renderGraph({ noDataNote: note });
    expect(await screen.findByText(note)).toBeVisible();
    expect(screen.queryByText("updates")).not.toBeInTheDocument();
  });

  it("shows the current value once there is data", async () => {
    await renderGraph({
      noDataNote: note,
      data: [{ timestamp: endTime.getTime() - 60_000, lag: 42 }],
    });
    const unit = await screen.findByText("updates");
    expect(unit.parentElement).toHaveTextContent("42 updates");
    expect(screen.queryByText(note)).not.toBeInTheDocument();
  });

  it("shows the current value instead of the last data point", async () => {
    await renderGraph({
      noDataNote: note,
      currentValue: 7,
      data: [{ timestamp: endTime.getTime() - 60_000, lag: 42 }],
    });
    const unit = await screen.findByText("updates");
    expect(unit.parentElement).toHaveTextContent("7 updates");
  });

  it("shows the note when the current value is null, even with data", async () => {
    await renderGraph({
      noDataNote: note,
      currentValue: null,
      data: [{ timestamp: endTime.getTime() - 60_000, lag: 0 }],
    });
    expect(await screen.findByText(note)).toBeVisible();
    expect(screen.queryByText("updates")).not.toBeInTheDocument();
  });

  it("picks a byte unit that fits a current value above the plotted data", async () => {
    await renderGraph({
      yAxisUnitType: "bytes",
      unitLabel: (_, yAxisUnit) => `${yAxisUnit} WAL`,
      currentValue: 10 * 1024 * 1024,
      data: [{ timestamp: endTime.getTime() - 60_000, lag: 500 }],
    });
    const unit = await screen.findByText("MB WAL");
    expect(unit.parentElement).toHaveTextContent("10 MB WAL");
  });

  it("keeps the axis's byte unit for a current value below the plotted data", async () => {
    await renderGraph({
      yAxisUnitType: "bytes",
      unitLabel: (_, yAxisUnit) => `${yAxisUnit} WAL`,
      currentValue: 512 * 1024,
      data: [{ timestamp: endTime.getTime() - 60_000, lag: 10 * 1024 * 1024 }],
    });
    const unit = await screen.findByText("MB WAL");
    expect(unit.parentElement).toHaveTextContent("0.5 MB WAL");
  });

  it("shows zero when there is no data and no note", async () => {
    await renderGraph({});
    const unit = await screen.findByText("updates");
    expect(unit.parentElement).toHaveTextContent("0 updates");
  });
});
