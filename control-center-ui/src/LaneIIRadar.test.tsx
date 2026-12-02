import { cleanup, fireEvent, render, screen, waitFor, within } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { LaneIIRadar } from "./LaneIIRadar";
import { readRadar, type RadarProjection } from "./radarProjection";

const walletId = "0x" + "a".repeat(40);
const contract = "KXBTC15M-TEST";
function fixture(): RadarProjection {
  return {
    schema: "BEEZ_RADAR_V1", mode: "fixture",
    sources: [{ id: "saved", label: "Test source", status: "verified", detail: "Fixture only.", sha256: null }],
    controls: { enabled: false, reason: "Replay quotes cannot admit a paper entry." },
    wallets: [{ id: walletId, name: "Fixture wallet", group: "PRIMARY", admission: "Selected by fixture",
      source: "saved", eligible: false, reasons: ["No contract quote"] }],
    markets: [
      { id: contract, title: "Test contract A", side: "YES", quote: "0.56", quote_kind: "Paper entry price", quote_state: "stale",
        quote_at: "2026-10-01T12:01:01Z", eligible: false, source: "saved", reasons: ["STALE_PRICE"],
        indicators: [{ name: "Fixture confluence", value: "2 / 3", detail: "Two votes in receipt.", scope: "entry" }] },
      { id: contract + "-B", title: "Test contract B", side: null, quote: null, quote_kind: null, quote_state: "missing",
        quote_at: null, eligible: false, source: "saved", reasons: ["MISSING_PRICE"], indicators: [] },
    ],
    activity: [
      { venue: "Polymarket", at: "2026-10-01T12:00:00Z", source: "saved", subject_id: walletId,
        kind: "Cohort selection", detail: "Fixture wallet admission." },
      { venue: "Kalshi", at: "2026-10-01T12:01:01Z", source: "saved", subject_id: contract,
        kind: "Historical paper decision", detail: "Fixture decision." },
    ],
  };
}

function response(value: unknown) {
  return new Response(JSON.stringify(value), { headers: { "Content-Type": "application/json" } });
}
afterEach(() => { cleanup(); vi.unstubAllGlobals(); });

describe("Lane II market radar", () => {
  it("separates recorded market quotes, cohort admissions and paper eligibility", async () => {
    const fetcher = vi.fn().mockResolvedValue(response(fixture()));
    vi.stubGlobal("fetch", fetcher);
    render(<LaneIIRadar />);
    await screen.findByText("Test fixture");
    const inspector = within(screen.getByRole("region", { name: "Selection details" }));
    expect(inspector.getByText("2 / 3")).toBeVisible();
    expect(inspector.getByText("Recorded paper entry")).toBeVisible();
    expect(inspector.getByText("Paper entry price")).toBeVisible();
    expect(inspector.getByText("0.56 · stale")).toBeVisible();
    expect(inspector.getByText("Stale price")).toBeVisible();
    expect(inspector.getByRole("button", { name: "Review paper entry" })).toBeDisabled();
    fireEvent.click(screen.getByRole("button", { name: /Test contract B/ }));
    expect(inspector.getByText("Missing price")).toBeVisible();
    expect(inspector.getByText("Time unavailable")).toBeVisible();
    fireEvent.click(screen.getByRole("button", { name: "Polymarket wallets" }));
    expect(inspector.getByText(walletId)).toBeVisible();
    expect(inspector.getByText("Selected by fixture")).toBeVisible();
    expect(inspector.getByText("No contract quote")).toBeVisible();
    expect(screen.queryByText("Test contract A")).toBeNull();
    expect(fetcher).toHaveBeenCalledTimes(1);
    expect(fetcher).toHaveBeenCalledWith("/api/radar", expect.objectContaining({ mode: "same-origin" }));
    expect(fetcher.mock.calls[0][1].method ?? "GET").toBe("GET");
  });

  it("orders recorded activity and filters it by venue and exact row", async () => {
    vi.stubGlobal("fetch", vi.fn().mockResolvedValue(response(fixture())));
    render(<LaneIIRadar />);
    const timeline = within(await screen.findByRole("region", { name: "Activity timeline" }));
    expect(timeline.getAllByRole("listitem")[0]).toHaveTextContent("Fixture decision.");
    fireEvent.click(timeline.getByRole("checkbox"));
    expect(timeline.queryByText("Fixture wallet admission.")).toBeNull();
    fireEvent.click(screen.getByRole("button", { name: /Test contract B/ }));
    expect(timeline.getByText("No recorded activity for this row.")).toBeVisible();
    fireEvent.click(screen.getByRole("button", { name: "Polymarket wallets" }));
    expect(timeline.getByText("Fixture wallet admission.")).toBeVisible();
  });

  it("distinguishes an observed YES ask from a terminal WATCH signal", async () => {
    const snapshot = fixture();
    snapshot.markets[0].quote_kind = "Observed YES ask";
    snapshot.markets[0].indicators = [
      { name: "Recorded signal", value: "WATCH", detail: "PARTIAL_OBSERVATION_WINDOW", scope: "terminal" },
    ];
    vi.stubGlobal("fetch", vi.fn().mockResolvedValue(response(snapshot)));
    render(<LaneIIRadar />);
    const inspector = within(await screen.findByRole("region", { name: "Selection details" }));
    expect(inspector.getByText("Quote side").nextElementSibling).toHaveTextContent("YES");
    expect(inspector.getByText("Observed YES ask")).toBeVisible();
    expect(inspector.getByText("WATCH")).toBeVisible();
    expect(inspector.getByText("Terminal evaluation")).toBeVisible();
    expect(inspector.queryByText("Recorded paper entry")).toBeNull();
    expect(inspector.queryByText("Paper entry side")).toBeNull();
    expect(screen.getByRole("columnheader", { name: "Price side" })).toBeVisible();
  });

  it("labels saved replay and shows unavailable evidence without generating substitute rows", async () => {
    const snapshot = { ...fixture(), mode: "replay", markets: [], wallets: [], activity: [],
      sources: [{ id: "missing", status: "unavailable", sha256: null, label: "Capture was unavailable", detail: "No retained receipt." }] };
    vi.stubGlobal("fetch", vi.fn().mockResolvedValue(response(snapshot)));
    render(<LaneIIRadar />);
    expect(await screen.findByText("Saved replay")).toBeVisible();
    expect(screen.getByText("No Kalshi BTC 15-minute contracts available in this evidence.")).toBeVisible();
    fireEvent.click(screen.getByText("Evidence sources"));
    expect(screen.getByText("Capture was unavailable")).toBeVisible();
    expect(screen.queryByRole("button", { name: "Review paper entry" })).toBeNull();
  });

  it("rejects unsafe claims or malformed rows and permits a read-only retry", async () => {
    expect(() => readRadar({ ...fixture(), controls: { enabled: true, reason: "Untrusted" } })).toThrow();
    expect(() => readRadar({ ...fixture(), mode: "current" })).toThrow();
    expect(() => readRadar({ ...fixture(), markets: [{ ...fixture().markets[0], quote_state: "fresh" }] })).toThrow();
    const fetcher = vi.fn().mockResolvedValueOnce(response({ ...fixture(), wallets: [null] })).mockResolvedValueOnce(response(fixture()));
    vi.stubGlobal("fetch", fetcher);
    render(<LaneIIRadar />);
    expect(await screen.findByRole("alert")).toHaveTextContent("incomplete");
    expect(screen.queryByRole("button", { name: "Review paper entry" })).toBeNull();
    fireEvent.click(screen.getByRole("button", { name: "Retry evidence" }));
    await waitFor(() => expect(screen.getByText("Test fixture")).toBeVisible());
  });
});
