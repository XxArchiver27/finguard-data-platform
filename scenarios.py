"""April stress test. The simulator, never the scorer, knows the outcomes."""

import numpy as np
import pandas as pd

from bank import source

FIRST = pd.Timestamp("2025-04-01")
PERIOD = 28
WARM = 7


def day_events(day, size, seed):
    """Generate one event day, including benign multi-user devices."""
    rng = np.random.default_rng(np.random.SeedSequence([seed, day + WARM]))
    # Reuse the distributions from Q1, with independent daily seeds.
    df = source(90 + day + 1000 * seed, size).iloc[:size].copy()
    date = FIRST + pd.Timedelta(days=day)
    df["event_at"] = date + (df.event_at - df.event_at.dt.normalize())
    df["tx_id"] = (day + WARM + 1) * 1000000 + np.arange(size)
    df["customer_id"] = rng.integers(1, round(size * 1.8) + 1, size)
    df["device_id"] = np.where(df.new_device, 100000000 + df.tx_id, df.customer_id)
    # Several customers share a terminal within 25 minutes. Neither the
    # terminal ID nor a "scenario" column may be used as a model feature.
    groups = max(1, size // 900)
    for i in range(groups * (2 if day >= 14 else 1)):
        idx = np.arange(9 * i, 9 * i + 9)
        attack = i >= groups
        base = date + pd.Timedelta(minutes=int(rng.integers(420, 1300)))
        df.loc[idx, "event_at"] = base + pd.to_timedelta(
            rng.integers(0, 1500, 9), unit="s"
        )
        devices = np.zeros(9, dtype="int64")
        if attack:
            df.loc[idx, "is_fraud"] = rng.binomial(1, 0.62, 9)
            if day >= 21:
                # Rapid device rotation weakens the linkage heuristic.
                devices = np.arange(9) // 2
        df.loc[idx, "device_id"] = 200000000 + (day + WARM) * 100000 + i * 10 + devices
    lag = rng.integers(1, 75, size)
    slow = rng.random(size) < 0.025
    lag[slow] = rng.integers(1801, 7200, slow.sum())
    df["received_at"] = df.event_at + pd.to_timedelta(lag, unit="s")
    df["label_at"] = df.event_at + pd.to_timedelta(
        rng.integers(48, 121, size), unit="h"
    )
    return df


def deliveries(size, seed):
    """Partition on delivery time, carrying late events across midnight."""
    tail = None
    for d in range(-WARM, PERIOD + 1):
        end = FIRST + pd.Timedelta(days=d + 1)
        if d < PERIOD:
            today = day_events(d, size, seed)
            part = pd.concat([tail, today]) if tail is not None else today
            tail = part[part.received_at >= end]
            part = part[part.received_at < end]
        else:
            part = tail
        batch = part.sort_values(["received_at", "tx_id"]).reset_index(drop=True)
        if batch.empty:
            continue
        labels = batch[["tx_id", "is_fraud", "label_at"]]
        payments = batch.drop(columns=["is_fraud", "label_at"])
        bad = payments.head(1).copy()
        bad["amount_kop"] = -1
        bad["tx_id"] = -(d + WARM + 1)
        raw = pd.concat(
            [payments, payments.head(max(1, len(batch) // 150)), bad], ignore_index=True
        )
        yield d, raw, labels
