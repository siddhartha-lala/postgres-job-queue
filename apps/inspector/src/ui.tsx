import { useEffect, useRef, useState, type ReactNode } from "react";
import {
  CircleCheck,
  Check,
  Copy,
  LoaderCircle,
  LockKeyhole,
  CircleX,
  Timer,
  Ban,
  Clock3,
  X,
  AlertTriangle,
  FileText,
  Calculator,
  Send,
  ClipboardCheck,
  Pause,
  Unplug,
} from "lucide-react";
import { names, type Step } from "./data";

export const statusLabel: Record<string, string> = {
  completed: "Completed",
  running: "Running",
  blocked: "Blocked",
  queued: "Queued",
  dead: "Failed",
  failed: "Failed",
  cancelled: "Cancelled",
  timeout: "Timed out",
  paused: "Paused",
  crashed: "Crashed",
  retry: "Retrying",
  waiting: "Waiting",
};
const icons: Record<string, typeof CircleCheck> = {
  completed: CircleCheck,
  running: LoaderCircle,
  blocked: LockKeyhole,
  queued: Clock3,
  dead: CircleX,
  failed: CircleX,
  timeout: Timer,
  cancelled: Ban,
  paused: Pause,
  crashed: Unplug,
  retry: AlertTriangle,
};
export function Status({ state }: { state: string }) {
  const Icon = icons[state] || Clock3;
  return (
    <span className={"status " + state}>
      <Icon className={state === "running" ? "rotate" : ""} size={14} />
      {statusLabel[state] || state}
    </span>
  );
}
export function Tile({ step }: { step: Step }) {
  const Icon = {
    Validate: ClipboardCheck,
    PDF: FileText,
    Tax: Calculator,
    Invoice: Send,
  }[step];
  return (
    <span aria-hidden className={"tile " + step}>
      <Icon size={21} strokeWidth={1.85} />
    </span>
  );
}
export function Clip({ value, label }: { value: string; label: string }) {
  const [copied, set] = useState(false);
  return (
    <button
      className="icon copy"
      aria-label={copied ? "Copied" : "Copy " + label}
      title={copied ? "Copied" : "Copy " + label}
      onClick={async () => {
        try {
          await navigator.clipboard.writeText(value);
          set(true);
          setTimeout(() => set(false), 1600);
        } catch {
          window.prompt("Copy " + label, value);
        }
      }}
    >
      {copied ? <Check size={15} /> : <Copy size={15} />}
    </button>
  );
}
export function Modal({
  title,
  close,
  children,
  wide = false,
}: {
  title: string;
  close: () => void;
  children: ReactNode;
  wide?: boolean;
}) {
  const ref = useRef<HTMLDialogElement>(null);
  useEffect(() => {
    const d = ref.current!;
    d.showModal();
    return () => d.close();
  }, []);
  return (
    <dialog
      ref={ref}
      aria-label={title}
      onCancel={close}
      className={wide ? "wide" : ""}
      onClick={(e) => {
        if (e.target === ref.current) close();
      }}
    >
      <div>
        <div className="bar">
          <h2>{title}</h2>
          <button aria-label="Close" className="icon" onClick={close}>
            <X />
          </button>
        </div>
        {children}
      </div>
    </dialog>
  );
}
export function StepName({ name }: { name: Step }) {
  return (
    <span className="step-name">
      <Tile step={name} />
      {names[name]}
    </span>
  );
}
