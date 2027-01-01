import { useState } from "react";
import {
  ListFilter,
  Activity,
  ChevronDown,
  ChevronRight,
  ChevronLeft,
  Download,
  Clock3,
  Play,
  Check,
  ShieldX,
  RotateCcw,
  TriangleAlert,
  Unlock,
  Layers,
  Pause,
  Search,
} from "lucide-react";
import { type Entry, type Step, names, labels, time, scenarios } from "./data";
import { Modal, StepName } from "./ui";

const kinds: Record<string, [typeof Check, string]> = {
  completed: [Check, "green"],
  claimed: [Play, "purple"],
  enqueued: [Layers, "gray"],
  unblocked: [Unlock, "blue"],
  rejected: [ShieldX, "red"],
  attempt_failed: [TriangleAlert, "red"],
  lease_expired: [Clock3, "amber"],
  simulated_fault: [Pause, "amber"],
  retry_scheduled: [RotateCcw, "amber"],
};
export function Timeline({
  events,
  live,
  select,
}: {
  events: Entry[];
  live: boolean;
  select: (s: Step) => void;
}) {
  const [filter, setFilter] = useState(""),
    [query, setQuery] = useState(""),
    [page, setPage] = useState(0),
    [detail, show] = useState<Entry | null>(null);
  const matches = events.filter(
    (e) =>
      (!filter || e.name === filter) &&
      [labels[e.kind], e.worker, names[e.name], e.kind, time(e.at)]
        .join(" ")
        .toLowerCase()
        .includes(query.toLowerCase()),
  );
  const end = Math.max(0, Math.ceil(matches.length / 8) - 1);
  const index = Math.min(page, end);
  function download() {
    const url = URL.createObjectURL(
      new Blob([JSON.stringify(matches, null, 2)], {
        type: "application/json",
      }),
    );
    const a = document.createElement("a");
    a.href = url;
    a.download = "relay-events.json";
    a.click();
    setTimeout(() => URL.revokeObjectURL(url), 500);
  }
  return (
    <section className="panel timeline">
      <div className="bar">
        <h2>
          <Activity />
          Event timeline <span className="count">{matches.length}</span>
          {live && (
            <span className="live">
              <i /> Live
            </span>
          )}
        </h2>
        <div className="table-tools">
          <label className="search">
            <Search />
            <input
              placeholder="Search events"
              aria-label="Search events"
              value={query}
              onChange={(e) => {
                setQuery(e.target.value);
                setPage(0);
              }}
            />
          </label>
          <label className="filter">
            <ListFilter />
            <select
              aria-label="Filter by job"
              value={filter}
              onChange={(e) => {
                setFilter(e.target.value);
                setPage(0);
              }}
            >
              <option value="">All jobs</option>
              {Object.entries(names).map(([n, label]) => (
                <option key={n} value={n}>
                  {label}
                </option>
              ))}
            </select>
            <ChevronDown />
          </label>
          <button
            className="outline square"
            aria-label="Download filtered events"
            title="Download filtered events"
            onClick={download}
            disabled={!matches.length}
          >
            <Download />
          </button>
        </div>
      </div>
      <div className="event-cols headings">
        <span>Time</span>
        <span>Event</span>
        <span>Job</span>
        <span>Worker</span>
        <span>Attempt</span>
      </div>
      {matches.slice(index * 8, index * 8 + 8).map((e) => {
        const [Icon, tone] = kinds[e.kind] || [TriangleAlert, "red"];
        return (
          <button
            className="event-cols entry"
            key={e.id}
            onClick={() => {
              select(e.name);
              show(e);
            }}
          >
            <time className="mono">
              {time(e.at)}
              <small>
                .{new Date(e.at).getMilliseconds().toString().padStart(3, "0")}
              </small>
            </time>
            <span className="kind">
              <span className={"glyph " + tone}>
                <Icon />
              </span>
              {labels[e.kind] || e.kind}
            </span>
            <StepName name={e.name} />
            <span className="worker mono">{e.worker || "—"}</span>
            <span className="attempt">{e.attempt ? "#" + e.attempt : "—"}</span>
            <ChevronRight className="end" />
          </button>
        );
      })}
      {!matches.length && (
        <div className="empty">
          No matching events. Try a different job or search.
        </div>
      )}
      <div className="pages">
        <span>
          {matches.length ? index * 8 + 1 : 0}–
          {Math.min(matches.length, index * 8 + 8)} of {matches.length} events
        </span>
        <button
          className="icon"
          aria-label="Previous events"
          disabled={!index}
          onClick={() => setPage(index - 1)}
        >
          <ChevronLeft />
        </button>
        <button
          className="icon"
          aria-label="Next events"
          disabled={index >= end}
          onClick={() => setPage(index + 1)}
        >
          <ChevronRight />
        </button>
      </div>
      {detail && (
        <Modal title={labels[detail.kind]} close={() => show(null)}>
          <div className="modal-body">
            <StepName name={detail.name} />
            <p>
              {new Date(detail.at).toLocaleString()}{" "}
              {detail.worker && " · " + detail.worker}{" "}
              {detail.attempt > 0 && " · Attempt " + detail.attempt}
            </p>
            {detail.kind === "simulated_fault" && (
              <p>{scenarios[String(detail.detail.action)]}</p>
            )}
            {detail.kind === "rejected" && (
              <p>
                The original attempt no longer owned this job. Its result was
                discarded.
              </p>
            )}
            <pre>{JSON.stringify(detail, null, 2)}</pre>
          </div>
        </Modal>
      )}
    </section>
  );
}
