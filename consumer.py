"""
Streaming consumer: reads from shared queue, applies tumbling window
aggregations, measures latency at p50/p95/p99.
"""
import queue
import time
import json
import threading
import numpy as np
from collections import defaultdict
from producer import event_queue, stop_event, run_producer


WINDOW_SIZE_SEC = 5   # tumbling window duration


def process_window(window_events: list) -> dict:
    """Aggregate a window of events."""
    if not window_events:
        return {}
    amounts   = [e["amount"] for e in window_events]
    actions   = defaultdict(int)
    for e in window_events:
        actions[e["action"]] += 1
    return {
        "window_start":   window_events[0]["timestamp"],
        "window_end":     window_events[-1]["timestamp"],
        "event_count":    len(window_events),
        "total_amount":   round(sum(amounts), 2),
        "avg_amount":     round(np.mean(amounts), 2),
        "top_action":     max(actions, key=actions.get),
        "action_counts":  dict(actions),
    }


def run_consumer():
    print("[CONSUMER] Started. Window size:", WINDOW_SIZE_SEC, "seconds")
    latencies      = []
    window_events  = []
    window_start   = time.time()
    total_consumed = 0
    results        = []

    while not (stop_event.is_set() and event_queue.empty()):
        try:
            event      = event_queue.get(timeout=0.5)
            t_received = time.time()

            # Parse producer timestamp for latency
            t_produced = event["timestamp"]
            latency_ms = (t_received - t_produced) * 1000
            latencies.append(latency_ms)

            window_events.append(event)
            total_consumed += 1

            # Tumbling window flush
            if time.time() - window_start >= WINDOW_SIZE_SEC:
                agg = process_window(window_events)
                agg["latency_p50"] = round(float(np.percentile(latencies[-len(window_events):], 50)), 2)
                agg["latency_p95"] = round(float(np.percentile(latencies[-len(window_events):], 95)), 2)
                agg["latency_p99"] = round(float(np.percentile(latencies[-len(window_events):], 99)), 2)
                results.append(agg)
                print(f"[WINDOW] count={agg['event_count']:,} "
                      f"p50={agg['latency_p50']}ms "
                      f"p95={agg['latency_p95']}ms "
                      f"p99={agg['latency_p99']}ms "
                      f"top={agg['top_action']}")
                window_events = []
                window_start  = time.time()

        except queue.Empty:
            continue

    # Final stats
    if latencies:
        print("\n========== STREAMING RESULTS ==========")
        print(f"Total consumed : {total_consumed:,}")
        print(f"Overall p50    : {np.percentile(latencies, 50):.2f} ms")
        print(f"Overall p95    : {np.percentile(latencies, 95):.2f} ms")
        print(f"Overall p99    : {np.percentile(latencies, 99):.2f} ms")
        print(f"Max latency    : {max(latencies):.2f} ms")
        print(f"Windows processed: {len(results)}")
        print("=======================================")
    return results


if __name__ == "__main__":
    # Run producer in background, consumer in foreground
    producer_thread = threading.Thread(target=run_producer)
    producer_thread.start()

    time.sleep(0.5)   # Let producer warm up
    run_consumer()

    producer_thread.join()
    print("[DONE] Streaming pipeline complete.")