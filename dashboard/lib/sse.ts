import { useEffect, useState } from "react";
import { useQueryClient } from "@tanstack/react-query";

export function useCaseEvents() {
  const queryClient = useQueryClient();
  const [connected, setConnected] = useState(false);

  useEffect(() => {
    const source = new EventSource("/api/proxy/v1/events/stream", {
      withCredentials: true,
    });
    const invalidate = (event?: MessageEvent) => {
      let id: number | undefined;
      if (event) {
        try {
          const data = JSON.parse(event.data);
          if (Number.isSafeInteger(data.id)) id = data.id;
        } catch {
          // Refresh all open details if the event cannot be scoped.
        }
      }
      void queryClient.invalidateQueries({
        queryKey: id ? ["case", id] : ["case"],
      });
      void queryClient.invalidateQueries({ queryKey: ["cases"] });
      void queryClient.invalidateQueries({ queryKey: ["case-metrics"] });
    };

    source.onopen = () => {
      setConnected(true);
      invalidate();
    };
    source.onerror = () => setConnected(false);
    source.addEventListener("case_created", invalidate);
    source.addEventListener("case_updated", invalidate);
    return () => source.close();
  }, [queryClient]);

  return connected;
}
