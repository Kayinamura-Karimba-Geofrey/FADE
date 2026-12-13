"use client";

import Link from "next/link";
import { usePathname } from "next/navigation";
import { useState } from "react";
import { Icon } from "./icon";
import { Brand } from "./ui";

export default function Workspace({ children }: { children: React.ReactNode }) {
  const pathname = usePathname();
  const [signingOut, setSigningOut] = useState(false);
  const [signOutError, setSignOutError] = useState(false);

  async function signOut() {
    setSigningOut(true);
    setSignOutError(false);
    try {
      const response = await fetch("/api/auth/logout", { method: "POST" });
      if (response.ok || response.status === 401) {
        window.location.replace("/login");
        return;
      }
    } catch {
      // Keep the current page available if the request fails.
    }
    setSignOutError(true);
    setSigningOut(false);
  }

  if (pathname === "/login") {
    return (
      <main id="main" tabIndex={-1}>
        {children}
      </main>
    );
  }

  const isCase = pathname.startsWith("/cases/");
  const isMetrics = pathname === "/metrics";

  return (
    <div className="workspace">
      <aside className="sidebar">
        <Link
          className="brand-link"
          href="/queue"
          aria-label="FADE review queue"
        >
          <Brand />
        </Link>
        <nav aria-label="Primary" className="primary-nav">
          <Link
            href="/queue"
            data-active={!isMetrics}
            aria-current={
              !isMetrics ? (isCase ? "location" : "page") : undefined
            }
          >
            <Icon name="queue" /> <span>Review queue</span>
          </Link>
          <Link
            href="/metrics"
            data-active={isMetrics}
            aria-current={isMetrics ? "page" : undefined}
          >
            <Icon name="chart" /> <span>Queue metrics</span>
          </Link>
        </nav>
        <div className="sidebar-footer">
          {signOutError && <p role="alert">Sign-out failed. Try again.</p>}
          <button
            type="button"
            className="sign-out"
            onClick={signOut}
            disabled={signingOut}
            aria-label={signingOut ? "Signing out" : "Sign out"}
          >
            <Icon name="logout" />{" "}
            <span>{signingOut ? "Signing out…" : "Sign out"}</span>
          </button>
        </div>
      </aside>

      <div className="workspace-body">
        <header className="topbar">
          <nav className="breadcrumbs" aria-label="Breadcrumb">
            <span>Case management</span>
            <Icon name="right" size={14} />
            {isCase ? (
              <>
                <Link href="/queue">Review queue</Link>
                <Icon name="right" size={14} />
                <span aria-current="page">Case detail</span>
              </>
            ) : (
              <span aria-current="page">
                {isMetrics ? "Queue metrics" : "Review queue"}
              </span>
            )}
          </nav>
          <span className="topbar-privacy">
            <Icon name="lock" size={14} /> Analyst console
          </span>
        </header>
        <main id="main" className="content" tabIndex={-1}>
          {children}
        </main>
      </div>
    </div>
  );
}
