import React from "react";
import ReactDOM from "react-dom/client";
import { App } from "./App";
import { LaneIIRadar } from "./LaneIIRadar";
import "./styles.css";

const radarSelected = new URLSearchParams(window.location.search).get("console") === "radar";

ReactDOM.createRoot(document.getElementById("root")!).render(
  <React.StrictMode>{radarSelected ? <LaneIIRadar /> : <App />}</React.StrictMode>
);
