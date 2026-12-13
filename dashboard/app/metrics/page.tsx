"use client";

import { useQuery } from "@tanstack/react-query";
import { useCaseEvents } from "@/lib/sse";
import { api } from "@/lib/api";
import { Icon } from "@/components/icon";
import {
  EmptyState,
  label,
  LoadError,
  number,
  SummaryCards,
} from "@/components/ui";

function Breakdown({
  heading,
  description,
  values,
  outcome = false,
}: {
  heading: string;
  description: string;
  values: Record<string, number>;
  outcome?: boolean;
}) {
  const entries = Object.entries(values).sort(
    (a, b) => b[1] - a[1] || a[0].localeCompare(b[0]),
  );
  const max = entries[0]?.[1] || 1;
  return (
    <section className="panel">
      <div className="panel-heading">
        <div>
          <h2>{heading}</h2>
          <p>{description}</p>
        </div>
      </div>
      {entries.length === 0 ? (
        <EmptyState
          icon="chart"
          title="No data yet"
          detail="This breakdown will appear as cases are reviewed."
        />
      ) : (
        <ul className="breakdown">
          {entries.map(([key, count]) => (
            <li key={key}>
              <div className="breakdown-label">
                <span>{label(key)}</span>
                <strong>{number(count)}</strong>
              </div>
              <div className="bar-track" aria-hidden="true">
                <div
                  className="bar-fill"
                  data-tone={
                    outcome && key === "FRAUD"
                      ? "red"
                      : outcome && key === "INCONCLUSIVE"
                        ? "amber"
                        : "green"
                  }
                  style={{ width: `${(count / max) * 100}%` }}
                />
              </div>
            </li>
          ))}
        </ul>
      )}
    </section>
  );
}

export default function MetricsPage() {
  useCaseEvents();
  const { data, isPending, isFetching, error, refetch, dataUpdatedAt } =
    useQuery({
      queryKey: ["case-metrics"],
      queryFn: api.metrics,
      refetchInterval: 30_000,
    });

  return (
    <section className="page-stack" aria-labelledby="metrics-heading">
      <header className="page-heading metrics-heading">
        <div>
          <h1 id="metrics-heading">Queue metrics</h1>
          <p>Monitor review volume, SLA breaches and case outcomes.</p>
        </div>
        <div className="metrics-refresh">
          {dataUpdatedAt > 0 && (
            <span>
              Updated{" "}
              {new Date(dataUpdatedAt).toLocaleTimeString([], {
                hour: "numeric",
                minute: "2-digit",
              })}
            </span>
          )}
          <button
            className="button button-small"
            type="button"
            onClick={() => void refetch()}
            disabled={isFetching}
          >
            <Icon
              name="refresh"
              size={15}
              className={isFetching ? "spin" : undefined}
            />{" "}
            Refresh
          </button>
        </div>
      </header>
      {error && (
        <LoadError
          title="Could not load queue metrics"
          error={error}
          retry={() => void refetch()}
          path="/metrics"
        />
      )}
      {(isPending || data) && (
        <SummaryCards
          loading={isPending}
          cards={[
            {
              label: "Open cases",
              value: data?.open,
              icon: "inbox",
              tone: "green",
            },
            {
              label: "In review",
              value: data?.in_review,
              icon: "activity",
              tone: "blue",
            },
            {
              label: "Escalated",
              value: data?.escalated,
              icon: "flag",
              tone: "amber",
            },
            {
              label: "Awaiting approval",
              value: data?.pending_approval,
              icon: "clock",
              tone: "amber",
            },
            {
              label: "SLA breaches",
              value: data?.breached,
              icon: "alert",
              tone: "red",
            },
            {
              label: "Resolved today (UTC)",
              value: data?.resolved_today,
              icon: "check",
              tone: "green",
            },
          ]}
        />
      )}
      {data && (
        <>
          <div className="panel resolution-time">
            <span className="summary-icon" data-tone="green">
              <Icon name="clock" size={22} />
            </span>
            <div>
              <h2>Median time to resolution</h2>
              <p>Cases resolved in the last 7 days</p>
            </div>
            <p className="time-value">
              {number(Math.round(data.median_resolution_minutes))}{" "}
              <small>min</small>
            </p>
          </div>
          <div className="breakdown-grid">
            <Breakdown
              heading="Recorded outcomes"
              description="Case counts by analyst verdict."
              values={data.by_outcome}
              outcome
            />
            <Breakdown
              heading="Resolution reasons"
              description="Most common reasons by case count."
              values={data.by_reason}
            />
          </div>
        </>
      )}
    </section>
  );
}
