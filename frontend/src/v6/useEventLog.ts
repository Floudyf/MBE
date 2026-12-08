import { useEffect, useRef, useState } from "react";
import type { V5FormalChildRun } from "../api";
import { fetchManagementEvents, type ManagementEvent } from "./api";

const activeStatuses = new Set(["running", "starting", "cancelling"]);

export function useEventLog(groupId: string, child: V5FormalChildRun, node?: string) {
  const [events, setEvents] = useState<ManagementEvent[]>([]);
  const [available, setAvailable] = useState<boolean>();
  const [error, setError] = useState("");
  const cursor = useRef(0);
  const running = activeStatuses.has(child.status);
  const childId = child.child_run_id;
  const attempt = child.attempt;

  useEffect(() => {
    if (!attempt && !running) return;
    const controller = new AbortController();
    let timer: number | undefined;

    async function poll() {
      try {
        const response = await fetchManagementEvents(groupId, childId, attempt, cursor.current, controller.signal, node);
        if (controller.signal.aborted) return;
        setAvailable(response.available);
        setError("");
        const advanced = response.next_cursor > cursor.current;
        if (advanced) {
          cursor.current = response.next_cursor;
          setEvents((previous) => [...previous, ...response.events].slice(-500));
        }
        if ((running && !response.terminal) || (advanced && response.events.length >= 100)) {
          timer = window.setTimeout(() => void poll(), response.events.length >= 100 ? 100 : 2000);
        }
      } catch (caught) {
        if (controller.signal.aborted) return;
        setError(caught instanceof Error ? caught.message : String(caught));
        if (running) timer = window.setTimeout(() => void poll(), 5000);
      }
    }

    void poll();
    return () => { controller.abort(); window.clearTimeout(timer); };
  }, [groupId, childId, attempt, running, node]);

  return { events, available, error };
}
