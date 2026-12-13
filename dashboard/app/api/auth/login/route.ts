import {
  API_BASE,
  problem,
  writeSession,
  type SessionPayload,
} from "@/lib/session";

type LoginBody = { username?: string; password?: string; code?: string };

export async function POST(request: Request) {
  let body: LoginBody | null;
  try {
    body = (await request.json()) as LoginBody | null;
  } catch {
    return problem(400, "INVALID_JSON", "request body must be JSON");
  }
  if (
    typeof body?.username !== "string" ||
    !body.username.trim() ||
    typeof body.password !== "string" ||
    !body.password
  ) {
    return problem(
      400,
      "INVALID_CREDENTIALS",
      "username and password are required",
    );
  }
  if (body.code != null && typeof body.code !== "string") {
    return problem(400, "INVALID_CODE", "verification code must be a string");
  }

  const res = await fetch(`${API_BASE}/v1/auth/login`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({
      username: body.username,
      password: body.password,
      code: body.code ?? "",
    }),
    cache: "no-store",
  }).catch(() => null);

  if (!res) {
    return problem(
      502,
      "AUTH_UNAVAILABLE",
      "could not reach the sign-in service",
    );
  }

  if (!res.ok) {
    // Pass the problem through, but never echo the submitted password.
    const text = await res.text();
    return new Response(text, {
      status: res.status,
      headers: {
        "Content-Type":
          res.headers.get("Content-Type") ?? "application/problem+json",
      },
    });
  }

  const session = (await res.json()) as SessionPayload;
  await writeSession(session);
  // Tokens stay server-side; the browser only learns who it signed in as.
  return Response.json({ user: session.user, scopes: session.scopes ?? [] });
}
