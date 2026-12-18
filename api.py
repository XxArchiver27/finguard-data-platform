"""Local-only inference. Callers supply already computed point-in-time aggregates."""

import json
from functools import lru_cache
from typing import Literal

import pandas as pd
from catboost import CatBoostClassifier
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, ConfigDict, Field

from desk import router
from report import FEATURES
from run import OUT

app = FastAPI(title="FinGuard • Fraud Analytics API", version="3.0.0")
app.include_router(router)


class Event(BaseModel):
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)
    amount_kop: int = Field(gt=0, examples=[120000])
    new_device: Literal[0, 1]
    foreign_tx: Literal[0, 1]
    category: Literal["Food", "Digital", "Travel", "Retail"]
    hour_utc: int = Field(ge=0, le=23)
    weekday: int = Field(ge=0, le=6, description="0 = воскресенье")
    prev_count: int = Field(ge=0, description="За предыдущие 7 дней")
    prev_avg_kop: float = Field(ge=0)


@lru_cache
def artifact():
    try:
        meta = json.loads((OUT / "metrics.json").read_text())
        model = CatBoostClassifier().load_model(str(OUT / "fraud.cbm"))
        return model, meta["model"]["threshold"]
    except FileNotFoundError:
        raise HTTPException(503, "Run python run.py first") from None


@app.post("/score")
def score(event: Event):
    model, t = artifact()
    proba = float(
        model.predict_proba(pd.DataFrame([event.model_dump()])[FEATURES])[0, 1]
    )
    return {"score": proba, "threshold": t, "send_to_review": proba >= t}
