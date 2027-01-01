export const names = {
  Validate: "Validate order",
  PDF: "Render PDF",
  Tax: "Calculate tax",
  Invoice: "Deliver invoice",
};
export type Step = keyof typeof names;
export type Job = {
  id: string;
  name: Step;
  status: string;
  worker: string | null;
  attempts: number;
  max_attempts: number;
  lease_expires_at: string | null;
  heartbeat_count: number;
  result: unknown;
  task: string;
  started_at: string | null;
  finished_at: string | null;
  last_error: string | null;
};
export type Entry = {
  id: number;
  name: Step;
  kind: string;
  at: string;
  worker: string | null;
  attempt: number;
  detail: Record<string, unknown>;
};
export type Run = {
  id: string;
  created_at: string;
  finished_at: string | null;
  status: string;
  preset: string;
  fault: string | null;
  completed: number;
};
export type Snapshot = {
  runs: Run[];
  selected: string | null;
  graph: { jobs: Job[]; events: Entry[]; receipt: string | null } | null;
  csrf: string;
  now: string;
  readonly: boolean;
  workers: {
    name: string;
    online: boolean;
    last_heartbeat: string;
    current: Step | null;
  }[];
};
export const scenarios: Record<string, string> = {
  normal: "Normal run",
  pause: "Pause worker",
  crash: "Simulate crash",
  retry: "Transient failure",
  fail: "Permanent failure",
};
export const labels: Record<string, string> = {
  claimed: "Job claimed",
  enqueued: "Job enqueued",
  completed: "Job completed",
  unblocked: "Job unblocked",
  rejected: "Stale write rejected",
  retry_scheduled: "Retry scheduled",
  lease_expired: "Lease expired",
  attempt_failed: "Attempt failed",
  dead: "Job failed",
  cancelled: "Job cancelled",
  simulated_fault: "Fault injected",
};
export const time = (s: string) => new Date(s).toTimeString().slice(0, 8);
export const date = (s: string) =>
  new Date(s).toLocaleDateString("en-US", { month: "short", day: "numeric" });
export const elapsed = (start: string, end: string) =>
  Math.max(0, (Date.parse(end) - Date.parse(start)) / 1000);
export function duration(seconds: number) {
  return (
    String(Math.floor(seconds / 60)).padStart(2, "0") +
    ":" +
    String(Math.floor(seconds % 60)).padStart(2, "0")
  );
}
export class HttpError extends Error {
  constructor(
    public status: number,
    message: string,
  ) {
    super(message);
  }
}
export async function request<T>(
  path: string,
  csrf?: string,
  body?: object,
): Promise<T> {
  const r = await fetch("/demo" + path, {
    signal: AbortSignal.timeout(6000),
    ...(body
      ? {
          method: "POST",
          headers: {
            "Content-Type": "application/json",
            "X-Relay-CSRF": csrf!,
          },
          body: JSON.stringify(body),
        }
      : {}),
  });
  if (!r.ok)
    throw new HttpError(
      r.status,
      (await r.json().catch(() => null))?.detail || "Unable to load this run.",
    );
  return r.json();
}

// A fixed, clearly labelled read-only example for capacity limits and offline viewing.
export function example(): Snapshot {
  const at = (s: number) =>
    new Date(Date.UTC(2026, 11, 1, 10, 10, s)).toISOString();
  const jobs = (Object.keys(names) as Step[]).map((name, i) => ({
    name,
    id: "example-" + name,
    status: "completed",
    worker: i === 2 ? "worker-b" : "worker-a",
    attempts: 1,
    max_attempts: name === "PDF" ? 3 : 1,
    lease_expires_at: null,
    heartbeat_count: name === "PDF" ? 3 : 0,
    task: name,
    started_at: at([0, 1, 1, 8][i]),
    finished_at: at([1, 8, 2, 9][i]),
    last_error: null,
    result: { success: true },
  }));
  const events = jobs
    .flatMap((j, i) =>
      ["claimed", "completed"].map((kind, k) => ({
        kind,
        id: 2 * i + k,
        name: j.name,
        worker: j.worker,
        attempt: 1,
        at: k ? j.finished_at : j.started_at,
        detail: {},
      })),
    )
    .sort((a, b) => b.at.localeCompare(a.at));
  return {
    selected: "example",
    csrf: "",
    now: at(9),
    workers: [],
    readonly: true,
    runs: [
      {
        id: "example",
        created_at: at(0),
        finished_at: at(9),
        status: "completed",
        completed: 4,
        preset: "normal",
        fault: null,
      },
    ],
    graph: { jobs, events, receipt: "example-receipt" },
  };
}
