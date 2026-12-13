import Link from "next/link";
import { ApiError, type CaseItem } from "@/lib/api";
import { Icon, type IconName } from "./icon";

const numberFormat = new Intl.NumberFormat("en-RW");
const timestampFormat = new Intl.DateTimeFormat("en-RW", {
  dateStyle: "medium",
  timeStyle: "short",
});

export function number(value: number) {
  return numberFormat.format(value);
}

export function timestamp(value: string) {
  return timestampFormat.format(new Date(value));
}

export function label(value: string) {
  if (value === "QA_SAMPLE") return "QA sample";
  if (value === "STEP_UP") return "Step-up";
  if (value === "STEP_UP_FAILED") return "Step-up failed";
  if (value === "LEGIT") return "Legitimate";
  const words = value.replace(/_/g, " ").toLowerCase();
  return words.charAt(0).toUpperCase() + words.slice(1);
}

export function age(minutes: number) {
  if (minutes < 1) return "<1 min";
  if (minutes < 60) return `${minutes} min`;
  if (minutes < 1440) return `${Math.floor(minutes / 60)}h ${minutes % 60}m`;
  return `${Math.floor(minutes / 1440)}d ${Math.floor((minutes % 1440) / 60)}h`;
}

export function Brand() {
  return (
    <div className="brand">
      <span className="brand-mark">
        <Icon name="shield" size={21} />
      </span>
      <span className="brand-copy">
        <strong>FADE</strong>
        <small>Fraud operations</small>
      </span>
    </div>
  );
}

export function Badge({
  children,
  tone = "neutral",
  dot = false,
}: {
  children: React.ReactNode;
  tone?: string;
  dot?: boolean;
}) {
  return (
    <span className="badge" data-tone={tone}>
      {dot && <span className="badge-dot" />}
      {children}
    </span>
  );
}

const sla = {
  ok: ["On track", "green"],
  breached: ["Breached", "red"],
  paused: ["Paused", "amber"],
  met: ["Met", "green"],
  none: ["No SLA", "neutral"],
};

export function SlaBadge({ state }: { state: CaseItem["sla_state"] }) {
  const [name, tone] = sla[state] ?? sla.none;
  return (
    <Badge tone={tone} dot>
      {name}
    </Badge>
  );
}

export function CaseBadge({ item }: { item: CaseItem }) {
  const tone =
    item.pending_approval || item.status === "ESCALATED"
      ? "amber"
      : item.status === "IN_REVIEW"
        ? "blue"
        : item.status === "RESOLVED"
          ? "green"
          : "neutral";
  return (
    <Badge tone={tone}>
      {item.pending_approval ? "Awaiting approval" : label(item.status)}
    </Badge>
  );
}

export function EmptyState({
  icon = "inbox",
  title,
  detail,
}: {
  icon?: IconName;
  title: string;
  detail: string;
}) {
  return (
    <div className="empty-state">
      <span className="empty-icon">
        <Icon name={icon} size={23} />
      </span>
      <p className="empty-title">{title}</p>
      <p>{detail}</p>
    </div>
  );
}

export function LoadError({
  title,
  error,
  retry,
  path,
}: {
  title: string;
  error?: Error | null;
  retry: () => void;
  path: string;
}) {
  const signedOut = error instanceof ApiError && error.status === 401;
  return (
    <div className="notice" data-tone="red" role="alert">
      <Icon name="alert" size={19} />
      <div>
        <strong>{signedOut ? "Your session has ended" : title}</strong>
        <p>
          {signedOut
            ? "Sign in to continue."
            : error?.message || "Try again to reload your data."}
        </p>
      </div>
      {signedOut ? (
        <Link
          className="button button-small"
          href={`/login?next=${encodeURIComponent(path)}`}
        >
          Sign in
        </Link>
      ) : (
        <button type="button" className="button button-small" onClick={retry}>
          Retry
        </button>
      )}
    </div>
  );
}

export type Summary = {
  label: string;
  value: number | undefined;
  icon: IconName;
  tone: string;
};

export function SummaryCards({
  cards,
  loading,
}: {
  cards: Summary[];
  loading: boolean;
}) {
  return (
    <dl className="summary-grid" aria-busy={loading}>
      {cards.map((card) => (
        <div className="summary-card" key={card.label}>
          <div className="summary-label">
            <dt>{card.label}</dt>
            <span className="summary-icon" data-tone={card.tone}>
              <Icon name={card.icon} size={18} />
            </span>
          </div>
          <dd>
            {loading ? (
              <span className="skeleton summary-skeleton" />
            ) : card.value === undefined ? (
              "—"
            ) : (
              number(card.value)
            )}
          </dd>
        </div>
      ))}
    </dl>
  );
}
