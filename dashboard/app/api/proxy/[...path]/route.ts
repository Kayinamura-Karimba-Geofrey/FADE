import { NextRequest } from "next/server";
import { API_BASE, problem, refreshSession, readSession } from "@/lib/session";

const HOP_BY_HOP = new Set([
  "host",
  "connection",
  "content-length",
  "accept-encoding",
  "cookie",
  "authorization",
]);

async function forward(
  req: NextRequest,
  token: string | undefined,
  body: ArrayBuffer | undefined,
) {
  const path = req.nextUrl.pathname.replace(/^\/api\/proxy/, "");
  const headers = new Headers();
  req.headers.forEach((value, key) => {
    if (!HOP_BY_HOP.has(key.toLowerCase())) headers.set(key, value);
  });
  if (token) headers.set("Authorization", `Bearer ${token}`);
  return fetch(`${API_BASE}${path}${req.nextUrl.search}`, {
    method: req.method,
    headers,
    body: req.method === "GET" || req.method === "HEAD" ? undefined : body,
    cache: "no-store",
    signal: req.signal,
  });
}

/**
 * Authenticated proxy from the browser to the decision API. The access token is
 * read from an httpOnly cookie and retried once after a refresh, so an expired
 * token never surfaces to the analyst as a failed action.
 */
async function handler(req: NextRequest) {
  const body =
    req.method === "GET" || req.method === "HEAD"
      ? undefined
      : await req.arrayBuffer();
  let upstream: Response;
  try {
    const { access } = await readSession();
    upstream = await forward(req, access, body);
    if (upstream.status === 401) {
      const refreshed = await refreshSession();
      if (refreshed) {
        await upstream.body?.cancel();
        upstream = await forward(req, refreshed, body);
      }
    }
  } catch {
    return problem(502, "API_UNAVAILABLE", "Could not reach the decision API.");
  }

  const headers = new Headers();
  for (const name of [
    "Content-Type",
    "Idempotent-Replay",
    "X-Accel-Buffering",
  ]) {
    const value = upstream.headers.get(name);
    if (value) headers.set(name, value);
  }
  headers.set("Cache-Control", "no-store");

  return new Response(upstream.body, { status: upstream.status, headers });
}

export {
  handler as GET,
  handler as POST,
  handler as PUT,
  handler as PATCH,
  handler as DELETE,
};
