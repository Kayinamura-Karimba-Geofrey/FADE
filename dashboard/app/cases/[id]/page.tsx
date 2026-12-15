"use client";
import { useCaseEvents } from "@/lib/sse";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import Link from "next/link";
import { useParams } from "next/navigation";
import { useState } from "react";
import {
  ApiError,
  api,
  type CaseEvent,
  type CaseItem,
  type Outcome,
} from "@/lib/api";
import { Icon } from "@/components/icon";
import {
  CaseBadge,
  EmptyState,
  label,
  LoadError,
  number,
  SlaBadge,
  timestamp,
} from "@/components/ui";

const reasons = [
  "CONFIRMED_FRAUD",
  "CUSTOMER_CONTACTED",
  "FALSE_POSITIVE",
  "INSUFFICIENT_EVIDENCE",
  "DUPLICATE_CASE",
];

type CaseAction = {
  name:
    | "note"
    | "resolve"
    | "approve"
    | "reject"
    | "assign"
    | "claim"
    | "release"
    | "escalate"
    | "reopen";
  run: () => Promise<{ case: CaseItem } | { event: CaseEvent }>;
  success: string;
};

export default function CasePage() {
  const { id: rawId } = useParams<{ id: string }>();
  const id = Number(rawId);
  return (
    <CaseReview
      key={rawId}
      id={id}
      validId={/^\d+$/.test(rawId) && Number.isSafeInteger(id) && id > 0}
    />
  );
}

function AssignmentForm({
  item,
  busy,
  submit,
}: {
  item: CaseItem;
  busy: boolean;
  submit: (ref: string) => void;
}) {
  const [selected, setSelected] = useState("");
  const directory = useQuery({
    queryKey: ["case-assignees"],
    queryFn: api.analysts,
    staleTime: 0,
  });
  const options =
    directory.data?.analysts.filter((a) => a.ref !== item.assignee_ref) ?? [];
  const target = options.find((a) => a.ref === selected);
  if (directory.isPending) return <p role="status">Loading analysts…</p>;
  if (directory.isError)
    return (
      <button
        type="button"
        className="button"
        onClick={() => void directory.refetch()}
      >
        Retry loading analysts
      </button>
    );
  if (!options.length)
    return <p className="muted">No other active analysts available.</p>;
  return (
    <form
      className="case-actions"
      onSubmit={(e) => {
        e.preventDefault();
        if (target && !busy) submit(target.ref);
      }}
    >
      <label className="field">
        Assign to analyst
        <select
          required
          disabled={busy}
          value={target?.ref ?? ""}
          onChange={(e) => setSelected(e.target.value)}
        >
          <option disabled value="">
            Select analyst
          </option>
          {options.map((a) => (
            <option key={a.ref} value={a.ref}>
              {a.name} ({a.ref})
            </option>
          ))}
        </select>
      </label>
      <button className="button" disabled={!target || busy} type="submit">
        {item.assignee_ref ? "Reassign case" : "Assign case"}
      </button>
    </form>
  );
}

function CaseReview({ id, validId }: { id: number; validId: boolean }) {
  const queryClient = useQueryClient();
  useCaseEvents();
  const [rejection, setRejection] = useState("");
  const [note, setNote] = useState("");
  const [outcome, setOutcome] = useState<Outcome | "">("");
  const [reason, setReason] = useState("");
  const [followUp, setFollowUp] = useState("");
  const [message, setMessage] = useState<{
    text: string;
    error?: boolean;
  } | null>(null);
  const { data, isPending, error, refetch } = useQuery({
    queryKey: ["case", id],
    queryFn: () => api.case(id),
    enabled: validId,
    refetchInterval: 30000,
  });
  const action = useMutation({
    mutationFn: (request: CaseAction) => request.run(),
    onMutate: () => setMessage(null),
    onSuccess: async (result, request) => {
      if (request.name === "reject") setRejection("");
      if (request.name === "note") setNote("");
      setMessage({
        text:
          request.name === "resolve" &&
          "case" in result &&
          result.case.pending_approval
            ? "Resolution recorded. A second reviewer must approve it."
            : request.success,
      });
      await Promise.all([
        queryClient.invalidateQueries({ queryKey: ["case", id] }),
        queryClient.invalidateQueries({ queryKey: ["cases"] }),
        queryClient.invalidateQueries({ queryKey: ["case-metrics"] }),
      ]);
    },
    onError: async (err) => {
      setMessage({
        text:
          err instanceof ApiError
            ? err.message
            : "The action failed. Try again.",
        error: true,
      });
      if (err instanceof ApiError && err.code === "INVALID_ASSIGNEE")
        await queryClient.invalidateQueries({ queryKey: ["case-assignees"] });
      if (err instanceof ApiError && err.status === 409) await refetch();
    },
  });

  const back = (
    <Link href="/queue" className="back-link">
      <Icon name="left" size={16} /> Review queue
    </Link>
  );

  if (!validId || (error instanceof ApiError && error.status === 404)) {
    return (
      <div className="page-stack">
        {back}
        <div className="panel">
          <EmptyState
            title="Case not found"
            detail="Return to the review queue to select a case."
          />
        </div>
      </div>
    );
  }
  if (isPending)
    return (
      <div className="page-stack">
        {back}
        <p role="status" className="panel panel-inset">
          Loading case…
        </p>
      </div>
    );
  if (error || !data)
    return (
      <div className="page-stack">
        {back}
        <LoadError
          title="Could not load this case"
          error={error}
          retry={() => void refetch()}
          path={`/cases/${id}`}
        />
      </div>
    );

  const c = data.case;
  const perms = data.permissions;
  const canClaim =
    perms?.write &&
    (c.status === "OPEN" ||
      c.status === "ESCALATED" ||
      c.status === "REOPENED");
  const canResolve =
    perms?.resolve && (c.status === "IN_REVIEW" || c.status === "ESCALATED");
  const timeline = data.timeline ?? [];
  const busy = action.isPending;

  function recordResolution(event: React.FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (!outcome || !reason || (outcome === "INCONCLUSIVE" && !followUp))
      return;
    action.mutate({
      name: "resolve",
      run: () =>
        api.resolve(id, c.version, {
          outcome,
          reason_code: reason,
          confidence: "MEDIUM",
          follow_up_at:
            outcome === "INCONCLUSIVE"
              ? new Date(followUp).toISOString()
              : undefined,
        }),
      success:
        outcome === "INCONCLUSIVE"
          ? "Case resolved as inconclusive. Follow-up scheduled."
          : "Case resolved. Feedback label recorded.",
    });
  }

  function submitNote(event: React.FormEvent<HTMLFormElement>) {
    event.preventDefault();
    const text = note.trim();
    if (text)
      action.mutate({
        name: "note",
        run: () => api.note(id, text),
        success: "Note added.",
      });
  }

  return (
    <section className="page-stack" aria-labelledby="case-heading">
      {back}
      <header className="page-heading case-header">
        <div>
          <div className="case-title">
            <h1 id="case-heading">Case #{c.id}</h1>
            <CaseBadge item={c} />
          </div>
          <p>
            <span className="mono">
              {c.account_ref || "No account reference"}
            </span>
            <span aria-hidden="true"> · </span>
            {label(c.decision_class || c.source)}
          </p>
        </div>
        <SlaBadge state={c.sla_state} />
      </header>

      {message && (
        <div
          className="notice"
          data-tone={message.error ? "red" : "green"}
          role={message.error ? "alert" : "status"}
        >
          <Icon name={message.error ? "alert" : "check"} />
          <div>{message.text}</div>
        </div>
      )}

      <dl className="summary-grid case-summary">
        <div className="summary-card">
          <dt>Transaction amount</dt>
          <dd>
            {number(c.amount_total)} <small>RWF</small>
          </dd>
        </div>
        <div className="summary-card">
          <dt>Priority</dt>
          <dd>
            {c.priority}
            <small> / 100</small>
          </dd>
        </div>
        <div className="summary-card">
          <dt>Risk score</dt>
          <dd>
            {c.risk_score}
            <small> / 100</small>
          </dd>
        </div>
        <div className="summary-card">
          <dt>Linked decisions</dt>
          <dd>{number(c.linked_refs.length)}</dd>
        </div>
      </dl>

      <div className="case-grid">
        <div className="case-main">
          <section className="panel">
            <div className="panel-heading">
              <div>
                <h2>Resolution</h2>
                <p>Record the outcome of your investigation.</p>
              </div>
            </div>
            <div className="panel-inset resolution-body">
              {c.status === "RESOLVED" ? (
                <dl className="resolution-summary">
                  <div>
                    <dt>Outcome</dt>
                    <dd>{c.outcome ? label(c.outcome) : "—"}</dd>
                  </div>
                  <div>
                    <dt>Reason</dt>
                    <dd>{c.reason_code ? label(c.reason_code) : "—"}</dd>
                  </div>
                  {c.follow_up_at && (
                    <div>
                      <dt>Follow-up</dt>
                      <dd>{timestamp(c.follow_up_at)}</dd>
                    </div>
                  )}
                  {c.resolved_at && (
                    <div>
                      <dt>Resolved</dt>
                      <dd>{timestamp(c.resolved_at)}</dd>
                    </div>
                  )}
                </dl>
              ) : canResolve ? (
                <form className="resolution-form" onSubmit={recordResolution}>
                  <label className="field">
                    Outcome
                    <select
                      value={outcome}
                      required
                      onChange={(e) =>
                        setOutcome(e.target.value as Outcome | "")
                      }
                    >
                      <option value="" disabled>
                        Select outcome
                      </option>
                      <option value="FRAUD">Fraud</option>
                      <option value="LEGIT">Legitimate</option>
                      <option value="INCONCLUSIVE">Inconclusive</option>
                    </select>
                  </label>
                  <label className="field">
                    Reason
                    <select
                      value={reason}
                      required
                      onChange={(e) => setReason(e.target.value)}
                    >
                      <option value="" disabled>
                        Select reason
                      </option>
                      {reasons.map((value) => (
                        <option key={value} value={value}>
                          {label(value)}
                        </option>
                      ))}
                    </select>
                  </label>
                  {outcome === "INCONCLUSIVE" && (
                    <label className="field">
                      Follow up by
                      <input
                        type="date"
                        value={followUp}
                        required
                        onChange={(e) => setFollowUp(e.target.value)}
                      />
                    </label>
                  )}
                  <div className="resolution-submit">
                    <button
                      className="button button-primary"
                      type="submit"
                      disabled={busy}
                    >
                      {busy && action.variables?.name === "resolve"
                        ? "Saving…"
                        : "Record resolution"}
                    </button>
                  </div>
                </form>
              ) : (
                <p className="muted">
                  {perms?.resolve
                    ? "Claim this case to record a resolution."
                    : "No resolution recorded."}
                </p>
              )}
              {c.pending_approval && (
                <div className="notice" data-tone="amber">
                  <Icon name="clock" />
                  <div>
                    <strong>Awaiting a second reviewer</strong>
                    <p>
                      Another reviewer must approve the outcome before it
                      reaches the feedback loop.
                    </p>
                  </div>
                  {perms?.approve && (
                    <button
                      className="button button-small"
                      type="button"
                      disabled={busy}
                      onClick={() =>
                        action.mutate({
                          name: "approve",
                          run: () => api.approve(id, c.version),
                          success: "Resolution approved.",
                        })
                      }
                    >
                      {busy && action.variables?.name === "approve"
                        ? "Approving…"
                        : "Approve resolution"}
                    </button>
                  )}
                </div>
              )}
              {c.pending_approval && perms?.reject && (
                <form
                  className="note-form"
                  onSubmit={(event) => {
                    event.preventDefault();
                    if (busy || !rejection.trim()) return;
                    action.mutate({
                      name: "reject",
                      run: () => api.reject(id, c.version, rejection.trim()),
                      success: "Resolution rejected. Case returned to review.",
                    });
                  }}
                >
                  <label className="field">
                    Reason for rejection
                    <textarea
                      required
                      rows={3}
                      value={rejection}
                      onChange={(event) => setRejection(event.target.value)}
                      disabled={busy}
                    />
                  </label>
                  <button
                    className="button button-small"
                    disabled={busy || !rejection.trim()}
                    type="submit"
                  >
                    Reject and return to review
                  </button>
                </form>
              )}
            </div>
          </section>

          <section className="panel">
            <div className="panel-heading">
              <div>
                <h2>Activity</h2>
                <p>Case events and analyst notes.</p>
              </div>
            </div>
            {perms?.note && (
              <form className="panel-inset note-form" onSubmit={submitNote}>
                <label className="field">
                  Case note
                  <textarea
                    value={note}
                    onChange={(e) => setNote(e.target.value)}
                    rows={3}
                    maxLength={2000}
                    placeholder="Add an observation or investigation detail…"
                    aria-describedby="note-guidance"
                  />
                </label>
                <div className="note-footer">
                  <p id="note-guidance">
                    Keep phone numbers, emails and card numbers out of case
                    notes.
                  </p>
                  <button
                    className="button button-small"
                    disabled={busy || !note.trim()}
                    type="submit"
                  >
                    {busy && action.variables?.name === "note"
                      ? "Adding…"
                      : "Add note"}
                  </button>
                </div>
              </form>
            )}
            {timeline.length > 0 ? (
              <ol className="timeline">
                {[...timeline].reverse().map((event) => (
                  <li key={event.id}>
                    <span className="timeline-dot" aria-hidden="true" />
                    <div className="timeline-title">
                      <strong>{label(event.type)}</strong>
                      <time dateTime={event.at}>{timestamp(event.at)}</time>
                    </div>
                    <p className="timeline-meta">
                      {event.actor}
                      {event.actor_role && <> · {label(event.actor_role)}</>}
                    </p>
                    {typeof event.payload?.text === "string" && (
                      <p className="timeline-note">{event.payload.text}</p>
                    )}
                  </li>
                ))}
              </ol>
            ) : (
              <p className="panel-inset muted">No activity recorded yet.</p>
            )}
          </section>
        </div>

        <aside className="case-aside" aria-label="Case controls and context">
          {(perms?.assign ||
            canClaim ||
            (perms?.write && c.status === "IN_REVIEW") ||
            perms?.reopen) && (
            <section className="panel">
              <div className="panel-heading">
                <h2>Case actions</h2>
              </div>
              <div className="panel-inset case-actions">
                {perms?.assign && (
                  <AssignmentForm
                    key={c.version}
                    item={c}
                    busy={busy}
                    submit={(ref) =>
                      action.mutate({
                        name: "assign",
                        run: () => api.assign(id, c.version, ref),
                        success: c.assignee_ref
                          ? "Case reassigned."
                          : "Case assigned.",
                      })
                    }
                  />
                )}
                {canClaim && (
                  <button
                    className="button button-primary"
                    disabled={busy}
                    type="button"
                    onClick={() =>
                      action.mutate({
                        name: "claim",
                        run: () => api.claim(id, c.version),
                        success: "Case claimed.",
                      })
                    }
                  >
                    {busy && action.variables?.name === "claim"
                      ? "Claiming…"
                      : "Claim case"}
                  </button>
                )}
                {perms?.write && c.status === "IN_REVIEW" && (
                  <>
                    <button
                      className="button"
                      disabled={busy}
                      type="button"
                      onClick={() =>
                        action.mutate({
                          name: "release",
                          run: () => api.release(id, c.version),
                          success: "Case returned to the queue.",
                        })
                      }
                    >
                      {busy && action.variables?.name === "release"
                        ? "Returning…"
                        : "Return to queue"}
                    </button>
                    <button
                      className="button"
                      disabled={busy}
                      type="button"
                      onClick={() =>
                        action.mutate({
                          name: "escalate",
                          run: () =>
                            api.escalate(id, c.version, "ANALYST_ESCALATION"),
                          success: "Case escalated.",
                        })
                      }
                    >
                      {busy && action.variables?.name === "escalate"
                        ? "Escalating…"
                        : "Escalate case"}
                    </button>
                  </>
                )}
                {perms?.reopen && (
                  <button
                    className="button"
                    disabled={busy}
                    type="button"
                    onClick={() =>
                      action.mutate({
                        name: "reopen",
                        run: () =>
                          api.reopen(id, c.version, "REOPENED_BY_LEAD"),
                        success: "Case reopened.",
                      })
                    }
                  >
                    {busy && action.variables?.name === "reopen"
                      ? "Reopening…"
                      : "Reopen case"}
                  </button>
                )}
              </div>
            </section>
          )}

          <section className="panel">
            <div className="panel-heading">
              <h2>Case details</h2>
            </div>
            <dl className="panel-inset detail-list">
              <div>
                <dt>Assignee</dt>
                <dd className={c.assignee_ref ? "mono" : undefined}>
                  {c.assignee_ref || "Unassigned"}
                </dd>
              </div>
              <div>
                <dt>Source</dt>
                <dd>{label(c.source)}</dd>
              </div>
              <div>
                <dt>Opened</dt>
                <dd>{timestamp(c.opened_at)}</dd>
              </div>
              {c.sla_due_at && (
                <div>
                  <dt>SLA due</dt>
                  <dd>{timestamp(c.sla_due_at)}</dd>
                </div>
              )}
              <div>
                <dt>Repeat account</dt>
                <dd>{c.repeat_account ? "Yes" : "No"}</dd>
              </div>
              {c.decision_ref && (
                <div>
                  <dt>Primary decision</dt>
                  <dd className="mono">{c.decision_ref}</dd>
                </div>
              )}
              <div>
                <dt>Version</dt>
                <dd>{c.version}</dd>
              </div>
            </dl>
            {c.linked_refs.length > 0 && (
              <details className="linked-details">
                <summary>Linked decision references</summary>
                <ul>
                  {c.linked_refs.map((ref) => (
                    <li key={ref} className="mono">
                      {ref}
                    </li>
                  ))}
                </ul>
              </details>
            )}
          </section>
        </aside>
      </div>
    </section>
  );
}
