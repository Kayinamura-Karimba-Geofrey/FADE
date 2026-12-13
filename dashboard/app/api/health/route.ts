import { API_BASE } from "@/lib/session";

export async function GET() {
  const upstream = await fetch(`${API_BASE}/readyz`, {
    cache: "no-store",
    signal: AbortSignal.timeout(2_000),
  }).catch(() => null);
  const ready = upstream?.ok ?? false;
  await upstream?.body?.cancel();

  return Response.json(
    { status: ready ? "ok" : "unavailable" },
    { status: ready ? 200 : 503, headers: { "Cache-Control": "no-store" } },
  );
}
