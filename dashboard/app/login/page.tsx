"use client";

import { useEffect, useRef, useState } from "react";
import { Brand } from "@/components/ui";
import { Icon } from "@/components/icon";

function landingPath() {
  const next = new URLSearchParams(window.location.search).get("next") ?? "";
  return /^\/(queue(?:\?[^#]*)?|metrics|cases\/\d+)$/.test(next)
    ? next
    : "/queue";
}

export default function LoginPage() {
  const [username, setUsername] = useState("");
  const [password, setPassword] = useState("");
  const [code, setCode] = useState("");
  const [needsCode, setNeedsCode] = useState(false);
  const [showPassword, setShowPassword] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [loading, setLoading] = useState(false);
  const verificationInput = useRef<HTMLInputElement>(null);

  useEffect(() => {
    if (needsCode) verificationInput.current?.focus();
  }, [needsCode]);

  async function onSubmit(event: React.FormEvent<HTMLFormElement>) {
    event.preventDefault();
    setLoading(true);
    setError(null);
    try {
      const res = await fetch("/api/auth/login", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ username, password, code }),
      });
      if (res.ok) {
        window.location.replace(landingPath());
        return;
      }
      const problem = await res.json().catch(() => null);
      if (problem?.code === "MFA_REQUIRED" || problem?.code === "MFA_INVALID") {
        setNeedsCode(true);
        setError(
          problem.code === "MFA_INVALID"
            ? "That verification code is invalid. Try a new code."
            : null,
        );
      } else {
        setError(
          res.status >= 500
            ? "Sign-in is temporarily unavailable. Try again."
            : res.status === 429 || res.status === 423
              ? "Too many attempts. Wait a moment and try again."
              : "Check your username and password and try again.",
        );
      }
    } catch {
      setError("Could not connect. Check your connection and try again.");
    } finally {
      setLoading(false);
    }
  }

  return (
    <div className="login-layout">
      <section className="login-brand-panel" aria-label="About FADE">
        <div className="hero-pattern" aria-hidden="true" />
        <Brand />
        <div className="login-brand-content">
          <Icon name="activity" size={29} />
          <h2>Fraud and Anomaly Detection Engine</h2>
          <p>
            Investigate flagged mobile-money activity and track cases from
            detection to resolution.
          </p>
        </div>
      </section>
      <section className="login-form-panel" aria-labelledby="login-heading">
        <form className="login-form" onSubmit={onSubmit}>
          <span className="login-lock">
            <Icon name="lock" size={21} />
          </span>
          <h1 id="login-heading">Sign in</h1>
          <p className="login-intro">
            Use your analyst account to access the review queue.
          </p>
          {error && (
            <div className="notice" data-tone="red" role="alert">
              <Icon name="alert" size={17} />
              <div>{error}</div>
            </div>
          )}
          <label className="field">
            Username
            <input
              name="username"
              value={username}
              onChange={(e) => setUsername(e.target.value)}
              autoComplete="username"
              required
            />
          </label>
          <label className="field" htmlFor="password">
            Password
          </label>
          <div className="password-field">
            <input
              id="password"
              name="password"
              type={showPassword ? "text" : "password"}
              value={password}
              onChange={(e) => setPassword(e.target.value)}
              autoComplete="current-password"
              required
            />
            <button
              className="password-toggle"
              type="button"
              onClick={() => setShowPassword(!showPassword)}
              aria-label={showPassword ? "Hide password" : "Show password"}
            >
              <Icon name={showPassword ? "eyeOff" : "eye"} />
            </button>
          </div>
          {needsCode && (
            <label className="field">
              Verification code
              <input
                ref={verificationInput}
                name="code"
                value={code}
                onChange={(e) => setCode(e.target.value)}
                autoComplete="one-time-code"
                inputMode="numeric"
                pattern="[0-9]{6}"
                maxLength={6}
                required
              />
            </label>
          )}
          <button
            className="button button-primary login-submit"
            disabled={loading}
            type="submit"
          >
            {loading ? "Signing in…" : "Sign in"}
            <Icon name="arrow" size={17} />
          </button>
        </form>
      </section>
    </div>
  );
}
