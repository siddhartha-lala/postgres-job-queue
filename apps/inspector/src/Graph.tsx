import { useState, useRef, useEffect } from "react";
import {
  Minus,
  Plus,
  Maximize2,
  Workflow,
  Server,
  HeartPulse,
  RotateCcw,
  CodeXml,
  ChevronRight,
  Timer,
  Scaling,
  Hash,
} from "lucide-react";
import {
  type Job,
  type Step,
  type Snapshot,
  type Run,
  names,
  elapsed,
} from "./data";
import { Tile, Status, Modal, Clip } from "./ui";

type GraphProps = {
  data: Snapshot;
  run: Run;
  select: (step: Step) => void;
  step: Step;
  now: string;
};
function state(j: Job, run: Run) {
  if (j.status === "running" && j.name === "PDF" && j.attempts === 1) {
    if (run.fault === "pause") return "paused";
    if (run.fault === "crash") return "crashed";
  }
  if (j.status === "queued" && j.attempts) return "retry";
  return j.status;
}
function Diagram({
  data,
  step,
  select,
  run,
  zoom,
}: { zoom: number } & GraphProps) {
  const wrap = useRef<HTMLDivElement>(null);
  const [area, size] = useState({ w: 840, h: 325 });
  useEffect(() => {
    const r = new ResizeObserver(([e]) =>
      size({ w: e.contentRect.width, h: e.contentRect.height }),
    );
    r.observe(wrap.current!);
    return () => r.disconnect();
  }, []);
  const small = area.w < 590;
  const width = small ? 390 : 860,
    height = small ? 395 : 324;
  const scale = Math.min(area.w / width, area.h / height, 1.4) * zoom;
  const pos: Record<Step, [number, number]> = small
    ? {
        Validate: [195, 57],
        PDF: [99, 198],
        Tax: [291, 198],
        Invoice: [195, 338],
      }
    : {
        Validate: [137, 162],
        PDF: [430, 82],
        Tax: [430, 242],
        Invoice: [723, 162],
      };
  const jobs = data.graph!.jobs;
  const states = Object.fromEntries(jobs.map((j) => [j.name, state(j, run)]));
  const links: [Step, Step][] = [
    ["Validate", "PDF"],
    ["Validate", "Tax"],
    ["Tax", "Invoice"],
    ["PDF", "Invoice"],
  ];
  return (
    <div ref={wrap} className="canvas">
      <div
        className="surface"
        style={{ width: width * scale, height: height * scale }}
      >
        <div
          className={"drawing " + (small ? "vertical" : "")}
          style={{ width, height, transform: "scale(" + scale + ")" }}
        >
          <svg
            viewBox={`0 0 ${width} ${height}`}
            aria-hidden="true"
            className="wires"
          >
            {links.map(([from, to]) => {
              const [x, y] = pos[from],
                [u, v] = pos[to];
              const sx = x + (small ? 0 : 102),
                sy = y + (small ? 39 : 0),
                tx = u - (small ? 0 : 102),
                ty = v - (small ? 39 : 0);
              const d = small
                ? `M${sx} ${sy} C${sx} ${sy + 42} ${tx} ${ty - 42} ${tx} ${ty}`
                : `M${sx} ${sy} C${sx + 55} ${sy} ${tx - 55} ${ty} ${tx} ${ty}`;
              const color =
                states[from] === "completed"
                  ? states[to] === "blocked"
                    ? "done"
                    : states[to] === "completed"
                      ? "done"
                      : "flow"
                  : "pending";
              return (
                <g key={from + to} className={color}>
                  <path d={d} />
                </g>
              );
            })}
          </svg>
          {jobs.map((j) => (
            <button
              key={j.name}
              className={"node " + states[j.name]}
              style={{ left: pos[j.name][0], top: pos[j.name][1] }}
              aria-pressed={j.name === step}
              onClick={() => select(j.name)}
            >
              {j.name !== "Validate" && <i className="port in" />}
              <Tile step={j.name} />
              <span>
                <strong>{names[j.name]}</strong>
                <Status state={states[j.name]} />
              </span>
              {j.name !== "Invoice" && <i className="port out" />}
            </button>
          ))}
        </div>
      </div>
    </div>
  );
}
export function Graph(props: GraphProps) {
  const [zoom, setZoom] = useState(100),
    [expanded, expand] = useState(false);
  const controls = (
    <div className="zoom">
      <button
        className="icon"
        aria-label="Zoom out"
        disabled={zoom <= 60}
        onClick={() => setZoom(zoom - 20)}
      >
        <Minus />
      </button>
      <button title="Reset zoom" onClick={() => setZoom(100)}>
        {zoom}%
      </button>
      <button
        className="icon"
        aria-label="Zoom in"
        disabled={zoom >= 180}
        onClick={() => setZoom(zoom + 20)}
      >
        <Plus />
      </button>
    </div>
  );
  return (
    <section className="panel graph">
      <div className="bar">
        <h2>
          <Workflow />
          Workflow graph
        </h2>
        <div className="row">
          {controls}
          <span className="divider" />
          <button
            className="icon"
            aria-label="Expand graph"
            title="Expand graph"
            onClick={() => expand(true)}
          >
            <Maximize2 />
          </button>
        </div>
      </div>
      <Diagram {...props} zoom={zoom / 100} />
      {expanded && (
        <Modal wide title="Workflow graph" close={() => expand(false)}>
          <div className="floating">{controls}</div>
          <Diagram {...props} zoom={zoom / 100} />
        </Modal>
      )}
    </section>
  );
}
export function Details({ step, run, data, now }: GraphProps) {
  const [inspect, set] = useState(false);
  const job = data.graph!.jobs.find((j) => j.name === step)!;
  const left = job.lease_expires_at ? elapsed(now, job.lease_expires_at) : 0;
  const active = job.status === "running";
  const taken = job.started_at
    ? elapsed(job.started_at, job.finished_at || now)
    : 0;
  const rows = [
    { Icon: Server, k: "Worker", v: job.worker || "Unassigned" },
    {
      Icon: RotateCcw,
      k: "Attempt",
      v: job.attempts + " of " + job.max_attempts,
    },
    { Icon: HeartPulse, k: "Heartbeats", v: job.heartbeat_count },
  ];
  return (
    <section className="panel details">
      <div className="bar">
        <h2>
          <Scaling />
          Job details
        </h2>
        <button className="text" onClick={() => set(true)}>
          <CodeXml /> Inspect <ChevronRight size={14} />
        </button>
      </div>
      <div className="detail-content">
        <div className="job-head">
          <Tile step={step} />
          <div>
            <h3>{names[step]}</h3>
            <div className="muted mono row">
              {job.id.slice(0, 8)}
              <Clip label="job ID" value={job.id} />
            </div>
          </div>
          <Status state={state(job, run)} />
        </div>
        <dl>
          {rows.map(({ Icon, k, v }) => (
            <div key={k}>
              <dt>
                <Icon />
                {k}
              </dt>
              <dd>{v}</dd>
            </div>
          ))}
        </dl>
        <div className="lease">
          <div className="row">
            <Timer />{" "}
            {active
              ? "Lease remaining"
              : job.started_at
                ? "Attempt duration"
                : "Lease status"}
            <strong>
              {active
                ? left.toFixed(1) + "s"
                : job.started_at
                  ? taken.toFixed(1) + "s"
                  : "Not claimed"}
            </strong>
          </div>
          {active ? (
            <div
              className="meter"
              role="meter"
              aria-label="Lease remaining"
              aria-valuemin={0}
              aria-valuemax={8}
              aria-valuenow={Math.min(left, 8)}
            >
              {Array.from({ length: 40 }, (_, i) => (
                <i
                  key={i}
                  className={
                    i < left * 5 ? (left < 3 ? "warning" : "filled") : ""
                  }
                />
              ))}
            </div>
          ) : (
            <div className="end-info">
              {step === "Invoice" && data.graph!.receipt
                ? "1 delivery receipt"
                : job.last_error ||
                  (job.status === "blocked"
                    ? "Waiting for parent jobs"
                    : job.status === "queued"
                      ? "Waiting for a worker"
                      : job.status === "cancelled"
                        ? "A parent job failed"
                        : "Lease released")}
            </div>
          )}
        </div>
      </div>
      {inspect && (
        <Modal title="Inspect job" close={() => set(false)}>
          <div className="modal-body">
            <span className="row">
              <Hash />
              {names[step]}{" "}
              <Clip label="job JSON" value={JSON.stringify(job, null, 2)} />
            </span>
            <pre>
              {JSON.stringify(
                {
                  ...job,
                  ...(step === "Invoice"
                    ? { receipt: data.graph!.receipt }
                    : {}),
                },
                null,
                2,
              )}
            </pre>
          </div>
        </Modal>
      )}
    </section>
  );
}
