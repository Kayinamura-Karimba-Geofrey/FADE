import { useEffect, useState } from "react";
import { useQueryClient } from "@tanstack/react-query";

export function useCaseEvents() {
  const queryClient = useQueryClient();
  const [connected, setConnected] = useState(false);

  useEffect(() => {
    const source = new EventSource("/api/proxy/v1/events/stream", {
      withCredentials: true,
    });
    const invalidate = () => {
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
