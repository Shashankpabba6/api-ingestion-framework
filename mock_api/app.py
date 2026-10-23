"""A small fake CRM API with realistic annoyances, to ingest from.

* /v1/contacts   cursor pagination, `updated_since` filter, sorted by (updated_at, id)
* /v1/deals      page/per_page pagination, `amount` is sometimes an int, sometimes a float
* /v1/events     Link-header pagination, append-only, `occurred_after` filter
* bearer token auth
* chaos: random 500s and 429s (with Retry-After), controlled by env vars
* POST /_admin/tick simulates time passing: contacts get updated, new ones arrive, and after
  the first tick contacts gain a `lifecycle_stage` field (schema drift)
"""
from __future__ import annotations

import base64
import os
import random
from datetime import datetime, timedelta, timezone

from fastapi import Depends, FastAPI, Header, HTTPException, Request, Response
from fastapi.responses import JSONResponse

TOKEN = os.getenv("MOCK_API_TOKEN", "dev-token")
ERROR_RATE = float(os.getenv("CHAOS_ERROR_RATE", "0.05"))
THROTTLE_RATE = float(os.getenv("CHAOS_429_RATE", "0.05"))
SEED = int(os.getenv("MOCK_SEED", "1"))

EPOCH = datetime(2026, 10, 1, tzinfo=timezone.utc)
STAGES = ["lead", "mql", "sql", "opportunity", "customer"]


def iso(dt: datetime) -> str:
    return dt.isoformat().replace("+00:00", "Z")


class Store:
    def __init__(self, seed: int):
        self.rng = random.Random(seed)
        self.now = EPOCH
        self.ticks = 0
        self.contacts: dict[int, dict] = {}
        self.deals: list[dict] = []
        self.events: list[dict] = []
        for _ in range(1200):
            self._new_contact()
        for i in range(1, 431):
            c = self.rng.choice(list(self.contacts.values()))
            amount = self.rng.choice([self.rng.randint(500, 90000), round(self.rng.uniform(500, 90000), 2)])
            self.deals.append({"id": i, "contact_id": c["id"], "name": f"Deal {i}", "amount": amount,
                               "currency": "INR", "stage": self.rng.choice(["open", "won", "lost"]),
                               "closed": self.rng.random() < 0.4})
        self._events(900)

    def _new_contact(self):
        cid = len(self.contacts) + 1
        self.now += timedelta(seconds=self.rng.randint(5, 90))
        self.contacts[cid] = {
            "id": cid, "firstName": f"First{cid}", "lastName": f"Last{cid}",
            "email": f"contact{cid}@example.com",
            "address": {"city": self.rng.choice(["Pune", "Delhi", "Chennai", "Kochi"]), "country": "IN"},
            "tags": self.rng.sample(["webinar", "trial", "enterprise", "partner", "newsletter"], k=self.rng.randint(0, 2)),
            "createdAt": iso(self.now), "updated_at": iso(self.now),
        }

    def _events(self, n):
        for _ in range(n):
            self.now += timedelta(seconds=self.rng.randint(1, 30))
            self.events.append({"event_id": f"ev_{len(self.events) + 1:06d}",
                                "contact_id": self.rng.randint(1, len(self.contacts)),
                                "type": self.rng.choice(["email_open", "page_view", "form_submit", "call"]),
                                "occurred_at": iso(self.now)})

    def tick(self):
        """An hour passes."""
        self.ticks += 1
        for c in self.rng.sample(list(self.contacts.values()), 60):
            self.now += timedelta(seconds=self.rng.randint(5, 50))
            c["address"]["city"] = self.rng.choice(["Pune", "Delhi", "Chennai", "Kochi", "Jaipur"])
            c["lifecycle_stage"] = self.rng.choice(STAGES)   # new field from tick 1 onwards
            c["updated_at"] = iso(self.now)
        for _ in range(40):
            self._new_contact()
            self.contacts[len(self.contacts)]["lifecycle_stage"] = "lead"
        self._events(150)
        return {"ticks": self.ticks, "contacts": len(self.contacts), "events": len(self.events), "now": iso(self.now)}


store = Store(SEED)
chaos_rng = random.Random(int(os.getenv("CHAOS_SEED", "42")))
app = FastAPI(title="Mock CRM API")


def auth(authorization: str = Header(default="")):
    if authorization != f"Bearer {TOKEN}":
        raise HTTPException(401, "bad token")


@app.middleware("http")
async def chaos(request: Request, call_next):
    if request.url.path.startswith("/v1/"):
        x = chaos_rng.random()
        if x < THROTTLE_RATE:
            return JSONResponse({"error": "rate limited"}, status_code=429, headers={"Retry-After": "1"})
        if x < THROTTLE_RATE + ERROR_RATE:
            return JSONResponse({"error": "upstream hiccup"}, status_code=500)
    return await call_next(request)


def _enc(updated_at: str, cid: int) -> str:
    return base64.urlsafe_b64encode(f"{updated_at}|{cid}".encode()).decode()


def _dec(c: str) -> tuple[str, int]:
    u, i = base64.urlsafe_b64decode(c.encode()).decode().split("|")
    return u, int(i)


@app.get("/v1/contacts", dependencies=[Depends(auth)])
def contacts(limit: int = 100, cursor: str | None = None, updated_since: str | None = None):
    rows = sorted(store.contacts.values(), key=lambda c: (c["updated_at"], c["id"]))
    if updated_since:
        rows = [c for c in rows if c["updated_at"] >= updated_since]
    if cursor:
        u, i = _dec(cursor)
        rows = [c for c in rows if (c["updated_at"], c["id"]) > (u, i)]
    page = rows[:limit]
    nxt = _enc(page[-1]["updated_at"], page[-1]["id"]) if len(rows) > limit else None
    return {"data": page, "meta": {"next_cursor": nxt, "count": len(page)}}


@app.get("/v1/deals", dependencies=[Depends(auth)])
def deals(page: int = 1, per_page: int = 50):
    s = (page - 1) * per_page
    return {"results": store.deals[s:s + per_page], "page": page, "total": len(store.deals)}


@app.get("/v1/events", dependencies=[Depends(auth)])
def events(request: Request, response: Response, per_page: int = 200, after_index: int = 0,
           occurred_after: str | None = None):
    rows = store.events if not occurred_after else [e for e in store.events if e["occurred_at"] > occurred_after]
    page = rows[after_index:after_index + per_page]
    if after_index + per_page < len(rows):
        q = f"per_page={per_page}&after_index={after_index + per_page}"
        if occurred_after:
            q += f"&occurred_after={occurred_after}"
        response.headers["Link"] = f'<{request.url.path}?{q}>; rel="next"'
    return page


@app.post("/_admin/tick")
def tick():
    return store.tick()


@app.get("/health")
def health():
    return {"ok": True}
