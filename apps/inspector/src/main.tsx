import { useEffect, useState, useRef } from "react";
import { createRoot } from "react-dom/client";
import {
  Workflow,
  History,
  Server,
  BookOpen,
  Moon,
  Sun,
  Play,
  FlaskConical,
  Timer,
  Boxes,
  ChevronRight,
  Check,
  ChevronDown,
  Pause,
  Unplug,
  TriangleAlert,
  RotateCcw,
  X,
  Info,
  CircleHelp,
  RefreshCw,
  Layers,
} from "lucide-react";
import "@fontsource-variable/geist";
import "@fontsource-variable/geist-mono";
import "./style.css";
import {
  type Snapshot,
  type Step,
  request,
  example,
  HttpError,
  elapsed,
  duration,
  time,
  date,
  scenarios,
  names,
} from "./data";
import { Status, Clip, Modal } from "./ui";
import { Graph, Details } from "./Graph";
import { Timeline } from "./Timeline";

const nav = { Inspector: Workflow, "Run history": History, Workers: Server };
type Page = keyof typeof nav;
const choices = [
  ["normal", Play, "Run all four jobs with regular heartbeats."],
  [
    "pause",
    Pause,
    "Stop renewals and reject the original result after recovery.",
  ],
  ["crash", Unplug, "Abandon this attempt and wait for a replacement."],
  ["retry", RotateCcw, "Fail once and retry with backoff."],
  ["fail", TriangleAlert, "Fail the PDF job and cancel invoice delivery."],
] as const;

function App() {
  const [page, go] = useState<Page>("Inspector");
  const [data, setData] = useState<Snapshot>();
  const [mode, modal] = useState<"guide" | "new" | "fault" | null>(null);
  const [selected, pick] = useState("normal");
  const [step, select] = useState<Step>("PDF");
  const [now, setNow] = useState(Date.now());
  const [dark, theme] = useState(localStorage.theme === "dark");
  const [error, notify] = useState("");
  const [busy, wait] = useState(false);
  const [offline, setOffline] = useState(false);
  const [fallback, setFallback] = useState(false);
  const offset = useRef(0),
    seq = useRef(0),
    inFlight = useRef(false);
  const view = useRef<string | null>(
    new URLSearchParams(location.search).get("run"),
  );
  const sample = useRef(example());
  const wanted = useRef(false);
  function route(id: string | null) {
    view.current = id;
    history.replaceState(
      null,
      "",
      id ? "?run=" + encodeURIComponent(id) : location.pathname,
    );
  }
  async function load() {
    const code = ++seq.current;
    try {
      const snapshot = await request<Snapshot>(
        view.current ? "?run=" + encodeURIComponent(view.current) : "",
      );
      if (code !== seq.current) return;
      offset.current = Date.parse(snapshot.now) - Date.now();
      setNow(Date.parse(snapshot.now));
      setOffline(false);
      if (
        !snapshot.runs.length &&
        !snapshot.readonly &&
        !wanted.current &&
        !inFlight.current
      ) {
        wanted.current = true;
        await start(snapshot, "normal", false);
        return;
      }
      if (!snapshot.runs.length) {
        setFallback(true);
      } else if (!view.current) {
        route(snapshot.selected);
      }
      setData(snapshot);
    } catch (e) {
      if (code !== seq.current) return;
      if (
        e instanceof HttpError &&
        [404, 422].includes(e.status) &&
        view.current
      ) {
        route(null);
        notify("That run is unavailable. Showing your most recent run.");
        return load();
      }
      setOffline(true);
      setData((prev) => prev || sample.current);
    }
  }
  async function start(s: Snapshot, preset: string, action: boolean) {
    if (inFlight.current) return;
    inFlight.current = true;
    seq.current++;
    wait(true);
    notify("");
    try {
      if (action)
        await request("/runs/" + s.selected + "/actions", s.csrf, {
          action: preset,
        });
      else {
        const res = await request<{ id: string }>("/runs", s.csrf, { preset });
        route(res.id);
      }
      select("PDF");
      go("Inspector");
      setFallback(false);
      modal(null);
    } catch (e) {
      if (e instanceof HttpError && e.status === 429) {
        setFallback(true);
        modal(null);
      }
      notify(
        e instanceof HttpError
          ? e.message
          : "Connection interrupted. Check the current run before trying again.",
      );
    } finally {
      inFlight.current = false;
      wait(false);
      await load();
    }
  }
  useEffect(() => {
    void load();
    let loading = false;
    const refresh = setInterval(async () => {
      if (loading || inFlight.current || document.hidden) return;
      loading = true;
      await load();
      loading = false;
    }, 1000);
    const clock = setInterval(() => setNow(Date.now() + offset.current), 200);
    return () => {
      clearInterval(refresh);
      clearInterval(clock);
    };
  }, []);
  useEffect(() => {
    document.documentElement.dataset.theme = dark ? "dark" : "light";
    localStorage.theme = dark ? "dark" : "light";
  }, [dark]);
  function open(id: string) {
    route(id);
    select("PDF");
    go("Inspector");
    setFallback(false);
    notify("");
    void load();
  }
  const display = fallback || !data?.graph ? sample.current : data;
  const run = display.runs.find((r) => r.id === display.selected)!;
  const clock = new Date(now).toISOString();
  const active = data?.runs.find((r) => r.status === "running");
  const readonly = !!(offline || data?.readonly || fallback);
  const pdf = display.graph!.jobs.find((j) => j.name === "PDF")!;
  const canFault =
    pdf.status === "running" && pdf.attempts === 1 && !run.fault && !readonly;
  const canStart = !active && !data?.readonly && !offline;
  const online = data?.workers.filter((w) => w.online).length || 0;
  const props = { data: display, run, now: clock, step, select };
  const newButton = (
    <button
      className="primary"
      disabled={busy || offline || data?.readonly}
      title="Choose a scenario"
      onClick={() => {
        pick("normal");
        modal("new");
      }}
    >
      <Play fill="currentColor" />
      New run
    </button>
  );
  return (
    <>
      <header>
        <div className="shell head">
          <div className="brand">
            <img src="/mark.svg" alt="" />
            Relay
          </div>
          <nav aria-label="Main">
            {(Object.keys(nav) as Page[]).map((n) => {
              const Icon = nav[n];
              return (
                <button
                  key={n}
                  aria-current={page === n ? "page" : undefined}
                  onClick={() => go(n)}
                >
                  <Icon />
                  {n}
                </button>
              );
            })}
          </nav>
          <div className="utilities">
            <button
              className={"health " + (offline || online === 0 ? "down" : "")}
              onClick={() => go("Workers")}
            >
              <i />
              {offline
                ? "Offline"
                : !data
                  ? "Connecting"
                  : online
                    ? "Engine online"
                    : "No workers"}
            </button>
            <span className="divider" />
            <button
              aria-label="Open guide"
              className="guide"
              onClick={() => modal("guide")}
            >
              <BookOpen />
              <span>Guide</span>
            </button>
            <button
              className="icon"
              aria-label={dark ? "Light theme" : "Dark theme"}
              onClick={() => theme(!dark)}
            >
              {dark ? <Sun /> : <Moon />}
            </button>
          </div>
        </div>
      </header>
      <main className="shell">
        {error && (
          <div role="alert" className="notice">
            <Info />
            {error}
            <button
              aria-label="Dismiss"
              className="icon"
              onClick={() => notify("")}
            >
              <X />
            </button>
          </div>
        )}
        {data && (readonly || (!online && !offline)) && (
          <div className="notice">
            <Info />
            {offline
              ? "Connection lost. Showing the last available snapshot."
              : fallback || data.readonly
                ? "Read-only example. Start a new run when capacity is available."
                : "No workers are online. Check your dashboard services."}
            <button
              className="text"
              onClick={() => {
                setFallback(false);
                void load();
              }}
            >
              <RefreshCw />
              Refresh
            </button>
          </div>
        )}
        {!data ? (
          <div className="loading">
            <RefreshCw className="rotate" />
            Connecting to Relay…
          </div>
        ) : page === "Inspector" ? (
          <>
            <div className="heading">
              <div>
                <div className="title">
                  <h1>Order fulfillment</h1>
                  <Status state={run.status} />
                </div>
                <div className="meta">
                  <span>
                    Run <code>{run.id.slice(0, 8)}</code>
                    <Clip value={run.id} label="run ID" />
                  </span>
                  <b />
                  <span>
                    <Timer />
                    {duration(
                      elapsed(
                        run.created_at,
                        run.finished_at || (offline ? data.now : clock),
                      ),
                    )}
                  </span>
                  <b />
                  <span>
                    <Boxes />
                    {run.completed} of 4 jobs
                  </span>
                </div>
              </div>
              <div className="actions">
                {active && active.id !== run.id ? (
                  <button className="outline" onClick={() => open(active.id)}>
                    View active run
                    <ChevronRight />
                  </button>
                ) : (
                  <button
                    className="outline"
                    title={
                      canFault
                        ? "Control the current PDF attempt"
                        : "Choose a fault for a new run"
                    }
                    disabled={busy || (!canFault && !canStart)}
                    onClick={() => {
                      pick("pause");
                      modal(canFault ? "fault" : "new");
                    }}
                  >
                    <FlaskConical />
                    Simulate fault
                    <ChevronDown />
                  </button>
                )}
                {newButton}
              </div>
            </div>
            {run.fault && run.status === "running" && (
              <div className="notice">
                <Info />
                {scenarios[run.fault]} ·{" "}
                {choices.find(([key]) => key === run.fault)?.[2]}
              </div>
            )}
            <div className="workspace">
              <Graph {...props} />
              <Details {...props} />
            </div>
            <Timeline
              key={run.id}
              events={display.graph!.events}
              live={run.status === "running" && !offline}
              select={select}
            />
          </>
        ) : page === "Run history" ? (
          <>
            <div className="heading">
              <div>
                <h1>Run history</h1>
                <p>
                  Order fulfillment runs in this session over the last 24 hours.
                </p>
              </div>
              {newButton}
            </div>
            <section className="panel list">
              {data.runs.map((r) => (
                <button key={r.id} onClick={() => open(r.id)}>
                  <span>
                    <strong>{scenarios[r.fault || r.preset]}</strong>
                    <code>{r.id.slice(0, 8)}</code>
                  </span>
                  <span>
                    {date(r.created_at)} · {time(r.created_at)}
                  </span>
                  <span>{r.completed} of 4 jobs</span>
                  <span>
                    {duration(elapsed(r.created_at, r.finished_at || clock))}
                  </span>
                  <Status state={r.status} />
                  <ChevronRight />
                </button>
              ))}
              {!data.runs.length && (
                <p className="empty">No runs yet in this session.</p>
              )}
            </section>
          </>
        ) : (
          <>
            <div className="heading">
              <div>
                <h1>Workers</h1>
                <p>Heartbeat status and jobs from this session.</p>
              </div>
              <button className="outline" onClick={() => go("Inspector")}>
                View inspector
                <ChevronRight />
              </button>
            </div>
            <section className="panel list workers">
              {data.workers.map((w) => (
                <div key={w.name}>
                  <strong>
                    <Server />
                    {w.name}
                  </strong>
                  <span className={"health " + (w.online ? "" : "down")}>
                    <i />
                    {w.online ? "Online" : "Offline"}
                  </span>
                  <span>Heartbeat {time(w.last_heartbeat)}</span>
                  <span>{w.current ? names[w.current] : "No session job"}</span>
                </div>
              ))}
              {!data.workers.length && (
                <p className="empty">No workers have registered yet.</p>
              )}
            </section>
          </>
        )}
        {data && (
          <footer>
            <span>
              <Layers /> PostgreSQL workflow engine
            </span>
            <button onClick={() => modal("guide")}>
              <CircleHelp /> How this demo works
            </button>
          </footer>
        )}
      </main>
      {mode && (
        <Modal
          title={
            mode === "guide"
              ? "Inspector guide"
              : mode === "new"
                ? "New run"
                : "Simulate fault"
          }
          close={() => modal(null)}
        >
          {mode === "guide" ? (
            <div className="modal-body help">
              <h3>Follow an order</h3>
              <p>
                Your first visit starts a synthetic order. Select a job on the
                graph to see who owns it. Two workers process four jobs. Invoice
                delivery waits for both PDF and tax.
              </p>
              <h3>Test recovery</h3>
              <p>
                During the first PDF attempt, choose Simulate fault. Pausing
                stops lease renewals. Once the 8-second lease expires, a worker
                can retry. The late attempt cannot overwrite an accepted result.
              </p>
              <h3>Inspect the evidence</h3>
              <p>
                Select an event for its details, or download the filtered
                timeline as JSON. The demo uses a text stub and a local receipt.
                No email is sent. Runs expire after 24 hours.
              </p>
              <button className="primary" onClick={() => modal(null)}>
                Got it
                <Check />
              </button>
            </div>
          ) : (
            <div className="modal-body">
              <p>
                {mode === "new"
                  ? active
                    ? "Choose the next scenario. You can start it when the active run finishes."
                    : "Choose a scenario for a synthetic order."
                  : "Apply a fault to the current Render PDF attempt."}
              </p>
              <div className="choices">
                {choices
                  .filter(([id]) => mode === "new" || id !== "normal")
                  .map(([id, Icon, description]) => (
                    <button
                      aria-pressed={selected === id}
                      key={id}
                      onClick={() => pick(id)}
                    >
                      <Icon />
                      <span>
                        <strong>{scenarios[id]}</strong>
                        {description}
                      </span>
                      {selected === id && <Check />}
                    </button>
                  ))}
              </div>
              <div className="actions">
                <button className="outline" onClick={() => modal(null)}>
                  Cancel
                </button>
                <button
                  className="primary"
                  disabled={
                    busy || (mode === "fault" ? !canFault : !canStart) || !data
                  }
                  onClick={() => start(data!, selected, mode === "fault")}
                >
                  {mode === "new" ? <Play /> : <FlaskConical />}
                  {mode === "new"
                    ? active
                      ? "Run in progress"
                      : "Start run"
                    : canFault
                      ? "Apply fault"
                      : "Attempt ended"}
                </button>
              </div>
            </div>
          )}
        </Modal>
      )}
    </>
  );
}
createRoot(document.getElementById("root")!).render(<App />);
