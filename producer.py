"""
Streaming event producer: generates realistic event patterns
(steady-state, burst, cooldown) into a shared in-memory queue.
"""
import queue
import time
import json
import random
import threading
import argparse
from datetime import datetime


# Shared queue — acts as our message broker
event_queue = queue.Queue(maxsize=50_000)
stop_event  = threading.Event()


def make_event(event_id: int, rate_label: str) -> dict:
    return {
        "event_id":   event_id,
        "user_id":    random.randint(1, 100_000),
        "action":     random.choice(["click","view","purchase","add_to_cart","search"]),
        "amount":     round(random.uniform(0, 500), 2),
        "category":   random.choice(["A","B","C","D","E"]),
        "device":     random.choice(["mobile","desktop","tablet"]),
        "timestamp":  time.time(),
        "rate_label": rate_label,
    }


def produce(target_rate: int, duration: int, label: str):
    """Produce events at target_rate msgs/sec for duration seconds."""
    print(f"[PRODUCER] {label}: {target_rate} msg/s for {duration}s")
    interval   = 1.0 / target_rate
    event_id   = 0
    t_end      = time.time() + duration

    while time.time() < t_end and not stop_event.is_set():
        t_start = time.time()
        try:
            event_queue.put_nowait(make_event(event_id, label))
            event_id += 1
        except queue.Full:
            pass  # Backpressure — drop and continue
        elapsed = time.time() - t_start
        sleep   = max(0, interval - elapsed)
        time.sleep(sleep)

    print(f"[PRODUCER] {label} phase done. Queue depth: {event_queue.qsize()}")


def run_producer():
    """Simulate: low → medium → burst → cooldown."""
    phases = [
        (100,   15, "low"),
        (1000,  15, "medium"),
        (5000,  15, "high_burst"),
        (200,   15, "cooldown"),
    ]
    for rate, duration, label in phases:
        produce(rate, duration, label)

    stop_event.set()
    print("[PRODUCER] All phases complete.")


if __name__ == "__main__":
    t = threading.Thread(target=run_producer)
    t.start()
    t.join()