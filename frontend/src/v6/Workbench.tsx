import type { ReactNode } from "react";

export function PageHeading({ title, description, actions }: { title: string; description?: string; actions?: ReactNode }) {
  return <header className="wb-page-heading">
    <div><h1>{title}</h1>{description && <p>{description}</p>}</div>
    {actions && <div className="wb-actions">{actions}</div>}
  </header>;
}

export function Panel({ title, children, actions, className = "" }: {
  title: string; children: ReactNode; actions?: ReactNode; className?: string;
}) {
  return <section className={`wb-panel ${className}`}>
    <div className="wb-panel-heading"><h2>{title}</h2>{actions && <div className="wb-actions">{actions}</div>}</div>
    {children}
  </section>;
}

export function Pill({ children, tone = "neutral" }: { children: ReactNode; tone?: "neutral" | "green" | "blue" | "orange" }) {
  return <span className={`wb-pill wb-pill--${tone}`}>{children}</span>;
}

export function Fact({ label, value, detail }: { label: string; value?: ReactNode; detail?: ReactNode }) {
  return <div className="wb-fact"><span>{label}</span><strong>{value ?? "—"}</strong>{detail && <small>{detail}</small>}</div>;
}

export function TabRow<T extends string>({ active, tabs, onSelect, label }: {
  active: T; tabs: Array<{ id: T; label: string }>; onSelect: (id: T) => void; label: string;
}) {
  return <div role="tablist" aria-label={label} className="wb-tabs">
    {tabs.map((tab) => <button key={tab.id} type="button" role="tab" aria-selected={tab.id === active} onClick={() => onSelect(tab.id)}>{tab.label}</button>)}
  </div>;
}

export function WorkbenchError({ message }: { message: string }) {
  return message ? <p className="wb-error" role="alert">{message}</p> : null;
}

export const messageText = (caught: unknown) => caught instanceof Error ? caught.message : String(caught);

export function formatBytes(value: number | null | undefined) {
  if (value == null) return "—";
  const divisions = ["B", "KiB", "MiB", "GiB", "TiB"];
  const index = Math.min(Math.floor(Math.log(Math.max(1, value)) / Math.log(1024)), divisions.length - 1);
  return `${(value / 1024 ** index).toLocaleString(undefined, { maximumFractionDigits: 1 })} ${divisions[index]}`;
}
