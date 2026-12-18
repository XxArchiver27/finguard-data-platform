import json
from pathlib import Path

import duckdb
import numpy as np
import pandas as pd
from catboost import CatBoostClassifier
from sklearn.metrics import average_precision_score

from bank import START

FEATURES = [
    "category",
    "new_device",
    "foreign_tx",
    "amount_kop",
    "hour_utc",
    "weekday",
    "prev_count",
    "prev_avg_kop",
]
THRESHOLDS = np.arange(1, 81) / 200
REVIEW_RUB = 50


def split(df):
    valid, test = [START + pd.Timedelta(days=i) for i in (50, 70)]
    return (
        df[df.label_at < valid],
        df[(df.event_at >= valid) & (df.label_at < test)],
        df[df.event_at >= test],
    )


def measure(df, flag):
    truth = df.is_fraud.to_numpy() == 1
    tp = int((truth & flag).sum())
    fp = int(flag.sum()) - tp
    missed = int(df.amount_kop.to_numpy()[truth & ~flag].sum()) / 100
    return dict(
        tp=tp,
        fp=fp,
        fn=int(truth.sum()) - tp,
        missed=missed,
        cost=round(missed + REVIEW_RUB * (tp + fp), 2),
    )


def top_daily(test, scores, budget=50):
    # A retrospective queue compiled once per UTC day, with tx_id as tie-breaker.
    frame = test[["tx_id", "event_at"]].assign(score=scores, day=test.event_at.dt.date)
    selected = (
        frame.sort_values(["score", "tx_id"], ascending=[False, True])
        .groupby("day")
        .head(budget)
    )
    return measure(test, frame.tx_id.isin(selected.tx_id).to_numpy())


def report(db, out):
    with duckdb.connect(str(db), read_only=True) as c:
        data = c.sql("""select f.*, t.is_fraud, t.label_at from features f join transactions t
                     using(tx_id) order by f.event_at, f.tx_id""").df()
        daily = c.sql("select * from daily order by dt,category").df()
        audit = c.sql("select * from audit order by batch_day").df()
        c.sql("select * from customer_month").df().to_csv(
            out / "customers.csv", index=False
        )
    daily.to_csv(out / "daily.csv", index=False)
    audit.to_csv(out / "audit.csv", index=False)
    train, val, test = split(data)
    model = CatBoostClassifier(
        iterations=110,
        depth=5,
        learning_rate=0.095,
        random_seed=13,
        verbose=False,
        allow_writing_files=False,
        thread_count=2,
        cat_features=["category"],
    )
    model.fit(train[FEATURES], train.is_fraud)
    model.save_model(str(out / "fraud.cbm"))
    pv, pt = [model.predict_proba(part[FEATURES])[:, 1] for part in (val, test)]
    best = int(np.argmin([measure(val, pv >= t)["cost"] for t in THRESHOLDS]))
    curve = [dict(threshold=float(t), **measure(test, pt >= t)) for t in THRESHOLDS]
    rule = ((test.new_device == 1) & (test.amount_kop >= 500000)).to_numpy()
    fixed = dict(
        by_score=top_daily(test, pt),
        by_amount=top_daily(test, test.amount_kop),
        by_exposure=top_daily(test, pt * test.amount_kop),
    )
    info = dict(
        fixed=fixed,
        rows=[len(x) for x in (train, val, test)],
        ap=average_precision_score(test.is_fraud, pt),
        rate=float(test.is_fraud.mean()),
        rule=measure(test, rule),
        index=best,
        model=curve[best],
        review=REVIEW_RUB,
        quality=audit[["received", "accepted", "rejected", "duplicate_count"]]
        .sum()
        .to_dict(),
    )
    print(info)
    (out / "metrics.json").write_text(json.dumps(info, indent=2), encoding="utf8")
    test[["tx_id", "event_at", "amount_kop", "is_fraud"]].assign(score=pt).to_csv(
        out / "test.csv", index=False
    )
    payload = dict(
        **info,
        curve=curve,
        daily=json.loads(daily.to_json(orient="records", date_format="iso")),
    )
    template = Path(__file__).with_name("dashboard.html").read_text(encoding="utf8")
    (out / "FinGuard.html").write_text(
        template.replace("__PAYLOAD__", json.dumps(payload)), encoding="utf8"
    )
