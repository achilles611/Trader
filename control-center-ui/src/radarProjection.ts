export type RadarSource = {
  id: string;
  label: string;
  status: "verified" | "unavailable";
  detail: string;
  sha256: string | null;
};

type EvidenceRow = {
  id: string;
  source: string;
  eligible: false;
  reasons: string[];
};

export type RadarWallet = EvidenceRow & { name: string; group: string; admission: string };
export type RadarMarket = EvidenceRow & {
  title: string;
  side: string | null;
  quote: string | null;
  quote_kind: string | null;
  quote_at: string | null;
  quote_state: "stale" | "missing";
  indicators: { name: string; value: string; detail: string; scope?: string }[];
};

export type RadarEvent = {
  at: string | null;
  venue: "Kalshi" | "Polymarket";
  subject_id: string;
  kind: string;
  detail: string;
  source: string;
};

export type RadarProjection = {
  schema: "BEEZ_RADAR_V1";
  mode: "replay" | "fixture";
  sources: RadarSource[];
  wallets: RadarWallet[];
  markets: RadarMarket[];
  activity: RadarEvent[];
  controls: { enabled: false; reason: string };
};

const object = (value: unknown): value is Record<string, unknown> =>
  typeof value === "object" && value !== null && !Array.isArray(value);
const string = (value: unknown): value is string => typeof value === "string";
const optional = (value: unknown) => value === null || string(value);
const list = (items: unknown, check: (item: unknown) => boolean) =>
  Array.isArray(items) && items.every(check);
const evidenceRow = (row: Record<string, unknown>) =>
  string(row.id) && row.eligible === false && string(row.source) && list(row.reasons, string);

export function readRadar(value: unknown): RadarProjection {
  if (!object(value) || value.schema !== "BEEZ_RADAR_V1" ||
      (value.mode !== "replay" && value.mode !== "fixture") ||
      !object(value.controls) || value.controls.enabled !== false || !string(value.controls.reason)) {
    throw new Error("The server did not return a supported replay or fixture.");
  }
  if (!list(value.sources, item => object(item) && string(item.id) && string(item.label) &&
          ["verified", "unavailable"].includes(String(item.status)) && string(item.detail) && optional(item.sha256)) ||
      !list(value.wallets, item => object(item) && evidenceRow(item) &&
          string(item.name) && string(item.group) && string(item.admission)) ||
      !list(value.markets, item => object(item) && evidenceRow(item) && string(item.title) &&
          optional(item.side) && optional(item.quote) && optional(item.quote_kind) && optional(item.quote_at) &&
          (item.quote_state === "missing" || item.quote_state === "stale") &&
          list(item.indicators, fact => object(fact) && string(fact.name) && string(fact.value) && string(fact.detail))) ||
      !list(value.activity, item => object(item) && optional(item.at) &&
          (item.venue === "Polymarket" || item.venue === "Kalshi") &&
          string(item.subject_id) && string(item.kind) && string(item.detail) && string(item.source))) {
    throw new Error("The evidence projection is incomplete.");
  }
  return value as RadarProjection;
}
