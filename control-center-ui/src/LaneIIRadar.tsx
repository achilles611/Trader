import { useEffect, useState } from "react";
import { api } from "./api";
import { readRadar, type RadarMarket, type RadarProjection, type RadarWallet } from "./radarProjection";
import "./laneIIRadar.css";

const RADAR_PATH = "/api/radar";
type Venue = "Kalshi" | "Polymarket";

function timestamp(value: string | null) {
  const parsed = value ? new Date(value) : null;
  return parsed && Number.isFinite(parsed.valueOf())
    ? parsed.toISOString().replace("T", " ").slice(0, 19) + " UTC"
    : "Time unavailable";
}

function label(value: string) {
  if (!/^[A-Z\d_]+$/.test(value) || !value.includes("_")) return value;
  const words = value.toLowerCase().replaceAll("_", " ");
  return words[0].toUpperCase() + words.slice(1);
}

function shortId(value: string) {
  return /^0x[a-f\d]{40}$/i.test(value) ? value.slice(0, 8) + "…" + value.slice(-6) : value;
}

function quoteText(market: RadarMarket) {
  return market.quote_state === "missing" || market.quote === null ? "Missing" : market.quote + " · stale";
}

function Indicators({ market }: { market: RadarMarket }) {
  const sections = [
    { scope: "terminal", title: "Terminal evaluation" },
    { scope: "entry", title: "Recorded paper entry" },
    { scope: "run", title: "Run policy" },
    { scope: "recorded", title: "Recorded readings" },
  ];
  return <section className="br-factors" aria-label="Beelzebub indicators">
    <h4>Beelzebub indicators</h4>
    {market.indicators.length ? sections.map(section => {
      const facts = market.indicators.filter(fact => {
        const scope = fact.scope === "entry" || fact.scope === "terminal" || fact.scope === "run" ? fact.scope : "recorded";
        return scope === section.scope;
      });
      if (!facts.length) return null;
      return <div key={section.title}><h5>{section.title}</h5><dl>{facts.map((fact, i) => <div key={i}>
        <dt>{label(fact.name)}</dt><dd><b>{fact.value}</b>{fact.detail && <small>{fact.detail}</small>}</dd>
      </div>)}</dl></div>;
    }) : <p>No indicators retained for this contract.</p>}
  </section>;
}

function EvidenceDetails({ row, view }: { row: RadarWallet | RadarMarket; view: RadarProjection }) {
  const source = view.sources.find(item => item.id === row.source);
  return <section className="br-panel br-inspector" aria-label="Selection details">
    <header className="br-panel-head"><h2>Selection details</h2><span className="br-kicker">{"indicators" in row ? "CONTRACT" : "WALLET"}</span></header>
    <div className="br-inside">
      <h3>{"name" in row ? row.name : row.title}</h3>
      <code className="br-id">{row.id}</code>
      <dl className="br-facts">
        {"group" in row ? <>
          <div><dt>Cohort group</dt><dd>{row.group}</dd></div>
          <div><dt>Recorded admission</dt><dd>{label(row.admission)}</dd></div>
        </> : <>
          <div><dt>{row.quote_kind === "Paper entry price" ? "Paper entry side" : "Quote side"}</dt><dd>{row.side || "Unknown"}</dd></div>
          <div><dt>{row.quote_kind || "Retained quote"}</dt><dd>{quoteText(row)}</dd></div>
          <div><dt>Quote observed</dt><dd>{timestamp(row.quote_at)}</dd></div>
        </>}
        <div><dt>Source</dt><dd>{source?.label || row.source}</dd></div>
      </dl>
      {"indicators" in row && <Indicators market={row}/>}
      <div className="br-gate"><h4>Manual paper eligibility</h4><b>Blocked</b>
        {row.reasons.length > 0 && <ul>{row.reasons.map((reason, i) => <li key={i}>{label(reason)}</li>)}</ul>}
      </div>
      <button type="button" className="br-paper" disabled aria-describedby="br-paper-reason">Review paper entry</button>
      <p className="br-hint" id="br-paper-reason">{label(view.controls.reason)}</p>
    </div>
  </section>;
}

function RadarWorkspace({ view }: { view: RadarProjection }) {
  const [venue, setVenue] = useState<Venue>(view.markets.length || !view.wallets.length ? "Kalshi" : "Polymarket");
  const [selectedId, select] = useState("");
  const [onlySelection, filterTimeline] = useState(false);
  const rows = venue === "Kalshi" ? view.markets : view.wallets;
  const selected = rows.find(row => row.id === selectedId) || rows[0];
  const verified = view.sources.filter(source => source.status === "verified").length;
  const sourceName = (id: string) => view.sources.find(source => source.id === id)?.label || id;
  const eventTime = (at: string | null) => at && Number.isFinite(Date.parse(at)) ? Date.parse(at) : -Infinity;
  const events = view.activity.filter(event => !onlySelection || (event.venue === venue && event.subject_id === selected?.id))
    .sort((a, b) => eventTime(b.at) - eventTime(a.at));
  return <>
    <div className="br-heading"><div><span className="br-kicker">LANE II · PREDICTION MARKETS</span><h1>Market radar</h1></div>
      <span className="br-mode">{view.mode === "fixture" ? "Test fixture" : "Saved replay"}</span>
    </div>
    <dl className="br-summary" aria-label="Evidence summary">
      <div><dt>Public cohort</dt><dd>{view.wallets.length} <small>wallets</small></dd></div>
      <div><dt>BTC 15-minute</dt><dd>{view.markets.length} <small>contracts</small></dd></div>
      <div><dt>Saved sources</dt><dd>{verified}<span> / {view.sources.length}</span> <small>verified</small></dd></div>
      <div><dt>Manual paper</dt><dd className="br-blocked">Blocked</dd></div>
    </dl>
    <div className="br-workspace">
      <section className="br-panel br-watch" aria-label="Watchlist">
        <header className="br-panel-head"><h2>Watchlist</h2><span className="br-kicker">{view.mode === "fixture" ? "FIXTURE" : "REPLAY"}</span></header>
        <div className="br-tabs" role="group" aria-label="Venue">
          {(["Kalshi", "Polymarket"] as const).map(option => <button key={option} type="button" aria-pressed={option === venue}
            onClick={() => { setVenue(option); select(""); }}>{option === "Kalshi" ? "Kalshi BTC 15m" : "Polymarket wallets"}</button>)}
        </div>
        <div className="br-table-wrap">
          <table><caption className="br-sr">{venue === "Kalshi" ? "Kalshi BTC 15-minute contracts" : "Polymarket public wallet cohort"}</caption>
            <thead><tr><th scope="col">{venue === "Kalshi" ? "Contract" : "Public wallet"}</th>
              <th scope="col">{venue === "Kalshi" ? "Price side" : "Cohort"}</th>
              <th scope="col">{venue === "Kalshi" ? "Replay quote" : "Admission"}</th></tr></thead>
            <tbody>{rows.map(row => <tr key={row.id} className={selected?.id === row.id ? "br-selected" : ""}>
              <th scope="row"><button type="button" aria-pressed={selected?.id === row.id} onClick={() => select(row.id)}>
                <strong>{"name" in row ? shortId(row.name) : row.title}</strong>
                <code>{shortId(row.id)}</code>
              </button></th>
              <td>{"side" in row ? row.side || "Unknown" : row.group}</td>
              <td><span className={"quote_state" in row ? "br-quote" : ""}>{"quote_state" in row ? quoteText(row) : label(row.admission)}</span>{"quote_kind" in row && row.quote_kind && <small className="br-quote-kind">{row.quote_kind}</small>}</td>
            </tr>)}</tbody>
          </table>
        </div>
        {!rows.length && <p className="br-empty">No {venue === "Kalshi" ? "Kalshi BTC 15-minute contracts" : "Polymarket public wallets"} available in this evidence.</p>}
      </section>
      {selected ? <EvidenceDetails row={selected} view={view}/> : <section className="br-panel"><header className="br-panel-head"><h2>Selection details</h2></header><p className="br-empty">No row available to inspect.</p></section>}
      <section className="br-panel br-timeline" aria-label="Activity timeline">
        <header className="br-panel-head"><h2>Activity timeline</h2>
          <label><input type="checkbox" checked={onlySelection} disabled={!selected} onChange={e => filterTimeline(e.target.checked)}/>Selected row only</label></header>
        {events.length ? <ol>{events.map((event, i) => <li key={i}>
          <time dateTime={event.at || undefined}>{timestamp(event.at)}</time>
          <div><span className="br-event-venue">{event.venue}</span><strong>{label(event.kind)}</strong>
            <p>{event.detail}</p><small>{shortId(event.subject_id)} · {sourceName(event.source)}</small></div>
        </li>)}</ol> : <p className="br-empty">No recorded activity {onlySelection ? "for this row" : "in this evidence"}.</p>}
      </section>
    </div>
    <details className="br-sources"><summary>Evidence sources <span>{verified} of {view.sources.length} verified</span></summary>
      {view.sources.length ? <ul>{view.sources.map(source => <li key={source.id}>
        <div><strong>{source.label}</strong><b>{source.status}</b></div><p>{source.detail}</p>
        {source.sha256 && <code>SHA-256 {source.sha256}</code>}
      </li>)}</ul> : <p className="br-empty">No saved sources available.</p>}
    </details>
  </>;
}

export function LaneIIRadar() {
  const [view, setView] = useState<RadarProjection | null>(null);
  const [error, setError] = useState("");
  const [attempt, retry] = useState(0);
  useEffect(() => {
    const controller = new AbortController();
    let mounted = true;
    const timeout = window.setTimeout(() => controller.abort(), 10000);
    setView(null); setError("");
    api<unknown>(RADAR_PATH, { signal: controller.signal, cache: "no-store", mode: "same-origin", redirect: "error" })
      .then(readRadar).then(next => { if (mounted) setView(next); })
      .catch(cause => { if (mounted) setError(controller.signal.aborted ? "The evidence request timed out." : cause instanceof Error ? cause.message : "Evidence unavailable."); })
      .finally(() => window.clearTimeout(timeout));
    return () => { mounted = false; window.clearTimeout(timeout); controller.abort(); };
  }, [attempt]);
  return <main className="br-shell">
    <div className="br-content"><header className="br-mast"><span className="br-wordmark"><i aria-hidden="true"/>BeezConsole</span>
      <a href="/?console=full">Full console ↗</a></header>
      {view ? <RadarWorkspace view={view}/> : <section className="br-loading"><span className="br-kicker">LANE II · PREDICTION MARKETS</span><h1>Market radar</h1>
        {error ? <><p role="alert">Evidence unavailable. {error}</p><button type="button" onClick={() => retry(v => v + 1)}>Retry evidence</button></> : <p role="status">Loading saved evidence…</p>}</section>}
    </div>
  </main>;
}
