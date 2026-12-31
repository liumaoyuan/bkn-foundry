import { afterEach, describe, expect, it, vi } from "vitest";

import {
  collectReportGraphRecords,
  fetchReportGraphRecordPage,
  listReportGraphs,
  normalizeReportGraphRecord,
  profileRecords,
} from "../data-import.js";
import { buildApp } from "../server.js";

afterEach(() => {
  vi.unstubAllGlobals();
});

describe("report graph data import", () => {
  it("flattens report-graph event fields for mapping", () => {
    const record = normalizeReportGraphRecord(
      {
        id: "event-1",
        event_type: "实弹射击",
        title: "RCR-18 RCR-18限制区实弹射击",
        location_name: "RCR-18限制区",
        participants: [{ name: "海军一四六舰队" }],
        evidence: [{ quote: "实弹射击" }],
        attributes: {
          notice_number: "RCR-18",
          height: "25000呎",
          time_raw_text: "2025-08-25T08:00:00+08:00~2025-08-25T16:00:00+08:00",
          centroid: [119.591389, 22.748333],
          bbox: [119.424722, 22.581667, 119.758056, 22.915],
          wkt: "POLYGON ((119.4 22.9, 119.7 22.9, 119.7 22.5, 119.4 22.9))",
        },
      },
      "event",
      "graph-1",
    );

    expect(record).toMatchObject({
      event_id: "event-1",
      notice_number: "RCR-18",
      height_limit: "25000呎",
      area_name: "RCR-18限制区",
      centroid_longitude: 119.591389,
      bbox_max_latitude: 22.915,
      participant_names: "海军一四六舰队",
      evidence_quote: "实弹射击",
      record_type: "event",
      __stable_record_id: "event-1",
    });
    expect(record.wkt).toContain("POLYGON");
    expect(
      profileRecords([record]).find((field) => field.name === "time_raw_text")
        ?.type,
    ).toBe("string");
  });

  it("rejects a partial report graph before replacing existing instances", async () => {
    vi.stubGlobal("fetch", vi.fn().mockResolvedValue(
      Response.json({ total: 2, entries: [{ id: "event-1" }] }),
    ));
    await expect(
      collectReportGraphRecords("token", "space-1", "graph-1", "event", 200, true),
    ).rejects.toThrow("报文图谱记录未完整读取");
  });

  it("lists graph libraries and reads graph-scoped records", async () => {
    const fetchMock = vi
      .fn()
      .mockResolvedValueOnce(
        new Response(
          JSON.stringify([
            {
              id: "graph-1",
              name: "台湾海军射击公告",
              report_count: 1,
              updated_at: "2026-12-28T06:40:59Z",
            },
          ]),
          { status: 200 },
        ),
      )
      .mockResolvedValueOnce(
        new Response(
          JSON.stringify({
            total: 1,
            entries: [
              {
                id: "entity-1",
                entity_type: "Location",
                canonical_name: "RCR-18限制区",
              },
            ],
          }),
          { status: 200 },
        ),
      );
    vi.stubGlobal("fetch", fetchMock);

    const graphs = await listReportGraphs("token", "space-1");
    const page = await fetchReportGraphRecordPage(
      "token",
      "space-1",
      "graph-1",
      "entity",
      1,
      50,
    );

    expect(graphs[0]).toMatchObject({ id: "graph-1", reportCount: 1 });
    expect(fetchMock).toHaveBeenNthCalledWith(
      1,
      "http://data-ingestion:8000/api/report-graph/graph-collections",
      expect.objectContaining({
        headers: expect.objectContaining({
          "x-data-ingestion-space": "space-1",
        }),
      }),
    );
    expect(fetchMock).toHaveBeenNthCalledWith(
      2,
      expect.stringContaining("/api/report-graph/entities?"),
      expect.objectContaining({
        headers: expect.objectContaining({
          "x-data-ingestion-graph": "graph-1",
        }),
      }),
    );
    expect(page.items[0]).toMatchObject({
      entity_id: "entity-1",
      record_type: "entity",
    });
  });

  it("exposes report graph libraries to the import wizard", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn().mockResolvedValue(
        new Response(
          JSON.stringify([
            { id: "graph-1", name: "台湾海军射击公告", report_count: 1 },
          ]),
          { status: 200 },
        ),
      ),
    );
    const app = buildApp();
    try {
      const response = await app.inject({
        method: "GET",
        url: "/api/copilot/data/report-graphs?spaceId=space-1",
        headers: { authorization: "Bearer token" },
      });
      expect(response.statusCode).toBe(200);
      expect(response.json().reportGraphs[0]).toMatchObject({
        id: "graph-1",
        name: "台湾海军射击公告",
      });
    } finally {
      await app.close();
    }
  });
});
