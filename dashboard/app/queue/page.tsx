"use client";

import { useQuery } from "@tanstack/react-query";
import Link from "next/link";
import { useSearchParams } from "next/navigation";
import { Suspense } from "react";
import { api, type CaseItem } from "@/lib/api";
import { useCaseEvents } from "@/lib/sse";
import { Icon } from "@/components/icon";
import {
  age,
  Badge,
  CaseBadge,
  EmptyState,
  label,
  LoadError,
  number,
  SlaBadge,
  SummaryCards,
} from "@/components/ui";

const filters = [
  { label: "All active", key: "", status: "OPEN,IN_REVIEW,ESCALATED,REOPENED" },
  { label: "Open", key: "open", status: "OPEN" },
  { label: "In review", key: "in-review", status: "IN_REVIEW" },
  { label: "Escalated", key: "escalated", status: "ESCALATED" },
  { label: "Awaiting approval", key: "pending", status: "RESOLVED" },
  { label: "Resolved", key: "resolved", status: "RESOLVED" },
];
const pageSize = 10;

function queueHref(filter: string, page = 1) {
  const params = new URLSearchParams();
  if (filter) params.set("status", filter);
  if (page > 1) params.set("page", String(page));
  const query = params.toString();
  return query ? `/queue?${query}` : "/queue";
}

function QueueRow({ item }: { item: CaseItem }) {
  const href = `/cases/${item.id}`;
  return (
    <tr>
      <td className="case-cell">
        <Link href={href} className="case-link">
          Case #{item.id}
        </Link>
        <span className="case-ref mono">{item.account_ref || "—"}</span>
      </td>
      <td data-label="Priority">
        <span className="priority-value">
          {item.priority}
          <span className="sr-only"> out of 100</span>
        </span>
        <meter
          className="priority-meter"
          aria-hidden="true"
          min={0}
          max={100}
          value={item.priority}
        />
      </td>
      <td data-label="Decision">
        {item.decision_class ? (
          <Badge
            tone={
              item.decision_class === "BLOCK"
                ? "red"
                : item.decision_class === "REVIEW"
                  ? "amber"
                  : "neutral"
            }
          >
            {label(item.decision_class)}
          </Badge>
        ) : (
          <span className="muted">—</span>
        )}
        <span className="cell-detail">{label(item.source)}</span>
      </td>
      <td data-label="Amount" className="amount-cell">
        {number(item.amount_total)} <span className="muted">RWF</span>
      </td>
      <td data-label="Age">{age(item.age_minutes)}</td>
      <td data-label="Status">
        <CaseBadge item={item} />
        <span className={`cell-detail ${item.assignee_ref ? "mono" : ""}`}>
          {item.assignee_ref || "Unassigned"}
        </span>
      </td>
      <td data-label="SLA">
        <SlaBadge state={item.sla_state} />
      </td>
      <td className="row-arrow">
        <Icon name="right" size={17} />
      </td>
    </tr>
  );
}

function QueueTable({ items }: { items?: CaseItem[] }) {
  return (
    <div className="table-scroll">
      <table className="queue-table" aria-busy={!items}>
        <caption className="sr-only">
          Cases ordered by highest priority, then oldest first
        </caption>
        <thead>
          <tr>
            <th scope="col">Case / Account</th>
            <th scope="col">Priority</th>
            <th scope="col">Decision</th>
            <th scope="col">Amount</th>
            <th scope="col">Age</th>
            <th scope="col">Status / Assignee</th>
            <th scope="col">SLA</th>
            <th scope="col">
              <span className="sr-only">Open case</span>
            </th>
          </tr>
        </thead>
        <tbody>
          {items
            ? items.map((item) => <QueueRow key={item.id} item={item} />)
            : Array.from({ length: 5 }, (_, row) => (
                <tr className="skeleton-row" key={row} aria-hidden="true">
                  {Array.from({ length: 8 }, (_, col) => (
                    <td key={col}>
                      <span className="skeleton table-skeleton" />
                    </td>
                  ))}
                </tr>
              ))}
        </tbody>
      </table>
    </div>
  );
}

function ReviewQueue() {
  const params = useSearchParams();
  const filter =
    filters.find((option) => option.key === (params.get("status") ?? "")) ??
    filters[0];
  const requestedPage = Number(params.get("page") ?? 1);
  const page =
    Number.isSafeInteger(requestedPage) &&
    requestedPage > 0 &&
    requestedPage <= Math.floor(Number.MAX_SAFE_INTEGER / pageSize)
      ? requestedPage
      : 1;
  const offset = (page - 1) * pageSize;
  const connected = useCaseEvents();
  const queue = useQuery({
    queryKey: ["cases", filter.key, page],
    queryFn: () =>
      api.queue({
        pendingOnly: filter.key === "pending",
        status: filter.status,
        limit: pageSize,
        offset,
      }),
    refetchInterval: 30_000,
  });
  const metrics = useQuery({
    queryKey: ["case-metrics"],
    queryFn: api.metrics,
    refetchInterval: 30_000,
  });
  const route = queueHref(filter.key, page);
  const lastPage = Math.max(1, Math.ceil((queue.data?.total ?? 0) / pageSize));
  const total = queue.data?.total ?? 0;

  function refresh() {
    void queue.refetch();
    void metrics.refetch();
  }

  return (
    <section className="page-stack" aria-labelledby="queue-heading">
      <header className="queue-hero">
        <div className="hero-pattern" aria-hidden="true" />
        <div className="hero-copy">
          <p className="hero-context">
            <Icon name="shield" size={15} /> Mobile-money fraud review
          </p>
          <h1 id="queue-heading">Review queue</h1>
          <p>Investigate flagged transactions and record case outcomes.</p>
        </div>
        <span className="connection" role="status" data-connected={connected}>
          <span />
          {connected ? "Live updates" : "Refreshes every 30s"}
        </span>
      </header>

      <SummaryCards
        loading={metrics.isPending}
        cards={[
          {
            label: "Open cases",
            value: metrics.data?.open,
            icon: "inbox",
            tone: "green",
          },
          {
            label: "In review",
            value: metrics.data?.in_review,
            icon: "activity",
            tone: "blue",
          },
          {
            label: "SLA breaches",
            value: metrics.data?.breached,
            icon: "alert",
            tone: "red",
          },
          {
            label: "Awaiting approval",
            value: metrics.data?.pending_approval,
            icon: "clock",
            tone: "amber",
          },
        ]}
      />
      {metrics.isError && !queue.isError && (
        <LoadError
          title="Queue totals unavailable"
          error={metrics.error}
          retry={() => void metrics.refetch()}
          path={route}
        />
      )}

      <section className="panel queue-panel" aria-labelledby="cases-heading">
        <div className="panel-heading queue-heading">
          <div>
            <div className="heading-with-count">
              <h2 id="cases-heading">Cases</h2>
              {queue.data && (
                <span className="count-pill">{number(total)}</span>
              )}
            </div>
            <p>Highest priority first. Older cases lead when scores tie.</p>
          </div>
          <button
            className="button button-small"
            onClick={refresh}
            disabled={queue.isFetching || metrics.isFetching}
            type="button"
          >
            <Icon
              name="refresh"
              size={15}
              className={queue.isFetching ? "spin" : undefined}
            />{" "}
            Refresh
          </button>
        </div>
        <nav className="filter-nav" aria-label="Filter cases by status">
          {filters.map((option) => (
            <Link
              key={option.key}
              href={queueHref(option.key)}
              scroll={false}
              aria-current={option.key === filter.key ? "page" : undefined}
            >
              {option.label}
            </Link>
          ))}
        </nav>

        {queue.isError && (
          <div className="panel-inset">
            <LoadError
              title="Could not load cases"
              error={queue.error}
              retry={refresh}
              path={route}
            />
          </div>
        )}
        {queue.isPending && <QueueTable />}
        {queue.data &&
          (queue.data.cases.length ? (
            <QueueTable items={queue.data.cases} />
          ) : (
            <EmptyState
              title={
                page > lastPage
                  ? "Page no longer available"
                  : "No matching cases"
              }
              detail={
                page > lastPage
                  ? "The queue has changed since this page was opened."
                  : "Cases will appear here when they match this status."
              }
            />
          ))}

        <footer className="table-footer">
          <span>
            {queue.data && queue.data.cases.length > 0
              ? `Showing ${number(offset + 1)}–${number(offset + queue.data.cases.length)} of ${number(total)}`
              : " "}
          </span>
          <nav className="pagination" aria-label="Cases pages">
            {page > lastPage && queue.data ? (
              <Link
                className="button button-small"
                href={queueHref(filter.key)}
                scroll={false}
              >
                First page
              </Link>
            ) : (
              <>
                {page > 1 ? (
                  <Link
                    className="button button-icon"
                    aria-label="Previous page"
                    href={queueHref(filter.key, page - 1)}
                    scroll={false}
                  >
                    <Icon name="left" size={16} />
                  </Link>
                ) : (
                  <button
                    className="button button-icon"
                    type="button"
                    disabled
                    aria-label="Previous page"
                  >
                    <Icon name="left" size={16} />
                  </button>
                )}
                <span>Page {number(page)}</span>
                {page < lastPage ? (
                  <Link
                    className="button button-icon"
                    aria-label="Next page"
                    href={queueHref(filter.key, page + 1)}
                    scroll={false}
                  >
                    <Icon name="right" size={16} />
                  </Link>
                ) : (
                  <button
                    className="button button-icon"
                    type="button"
                    disabled
                    aria-label="Next page"
                  >
                    <Icon name="right" size={16} />
                  </button>
                )}
              </>
            )}
          </nav>
        </footer>
      </section>
    </section>
  );
}

export default function QueuePage() {
  return (
    <Suspense
      fallback={
        <p role="status" className="panel panel-inset">
          Loading review queue…
        </p>
      }
    >
      <ReviewQueue />
    </Suspense>
  );
}
