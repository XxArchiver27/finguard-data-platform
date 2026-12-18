"""Local demo. One SQLite file per replay; analyst decisions never change labels."""

import json
import sqlite3
from contextlib import closing
from functools import lru_cache
from pathlib import Path
from typing import Literal
from uuid import UUID

from fastapi import APIRouter, HTTPException
from fastapi.responses import HTMLResponse
from pydantic import BaseModel, ConfigDict, Field

from lab import OUT

router = APIRouter()
SCHEMA = """
CREATE TABLE IF NOT EXISTS actions (
    request_id TEXT PRIMARY KEY,
    tx_id INTEGER NOT NULL,
    version INTEGER NOT NULL,
    status TEXT NOT NULL,
    note TEXT NOT NULL,
    created TEXT DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(tx_id,version)
);
"""


class Action(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    request_id: UUID
    version: int = Field(ge=0, le=1)
    status: Literal["review", "clear", "escalate"]
    note: str = Field(min_length=3, max_length=240)


@lru_cache(maxsize=4)
def snapshot(key):
    folder = OUT / "labs" / key
    data = json.loads((folder / "metrics.json").read_text(encoding="utf8"))
    return folder, data, {case["tx_id"]: case for case in data["examples"]}


def current(key=None):
    try:
        active = (OUT / "current.txt").read_text().strip()
        if key is not None and key != active:
            raise HTTPException(409, "Run changed. Reload the desk.")
        return snapshot(active)
    except FileNotFoundError:
        raise HTTPException(503, "Run python lab.py first") from None


@router.get("/desk", response_class=HTMLResponse)
def dashboard():
    _folder, data, _ = current()
    clean = [
        {k: v for k, v in x.items() if k not in ("is_fraud", "label_at")}
        for x in data["examples"]
    ]
    # Serving the template and replacing data prevents pre-decision label disclosure.
    template = Path(__file__).with_name("control.html").read_text(encoding="utf8")
    return template.replace(
        "__DATA__",
        json.dumps(dict(data, examples=clean, live=True)).replace("</", "<\\/"),
    )


def state(db, case):
    rows = db.execute(
        "SELECT version,status,note,created FROM actions WHERE tx_id=? ORDER BY version",
        (case["tx_id"],),
    ).fetchall()
    result = {
        "version": len(rows),
        "status": rows[-1][1] if rows else "open",
        "history": [
            {"version": v, "status": s, "note": n, "at": t} for v, s, n, t in rows
        ],
    }
    if len(rows) == 2:
        result.update(is_fraud=case["is_fraud"], label_at=case["label_at"])
    return result


def handle(key, tx, action=None):
    folder, _, pool = current(key)
    if tx not in pool:
        raise HTTPException(404, "Unknown demonstration case")
    with closing(sqlite3.connect(folder / "actions.sqlite", timeout=5)) as db:
        db.execute(SCHEMA)
        if action is None:
            return state(db, pool[tx])
        db.execute("BEGIN IMMEDIATE")
        uid = str(action.request_id)
        previous = db.execute(
            "SELECT tx_id,version,status,note FROM actions WHERE request_id=?", (uid,)
        ).fetchone()
        values = (tx, action.version + 1, action.status, action.note)
        if previous:
            if previous != values:
                raise HTTPException(409, "Reused request ID with different payload")
        else:
            before = state(db, pool[tx])
            allowed = {"open": ("review",), "review": ("clear", "escalate")}
            if action.version != before["version"] or action.status not in allowed.get(
                before["status"], ()
            ):
                raise HTTPException(409, "Invalid transition or stale version")
            db.execute(
                "INSERT INTO actions(request_id,tx_id,version,status,note) VALUES (?,?,?,?,?)",
                (uid, *values),
            )
        result = state(db, pool[tx])
        db.commit()
        return result


@router.get("/runs/{key}/cases/{tx}")
def get_case(key: str, tx: int):
    return handle(key, tx)


@router.post("/runs/{key}/cases/{tx}")
def transition(key: str, tx: int, action: Action):
    return handle(key, tx, action)
