"""Tiny Superset REST client: login, then get-or-create datasets, charts and dashboards by name."""
import json
import os
import time

import requests

BASE = "http://localhost:8088"


class Superset:
    def __init__(self) -> None:
        self.s = requests.Session()
        for _ in range(60):  # gunicorn starts in parallel with this script
            try:
                if self.s.get(f"{BASE}/health", timeout=5).ok:
                    break
            except requests.RequestException:  # refused or slow while gunicorn warms up
                pass
            time.sleep(5)
        token = self.s.post(f"{BASE}/api/v1/security/login", json={
            "username": os.environ["ADMIN_USER"], "password": os.environ["ADMIN_PASSWORD"],
            "provider": "db", "refresh": True}).json()["access_token"]
        self.s.headers.update({"Authorization": f"Bearer {token}", "Referer": BASE})
        csrf = self.s.get(f"{BASE}/api/v1/security/csrf_token/").json()["result"]
        self.s.headers["X-CSRFToken"] = csrf

    def _call(self, method: str, path: str, **kw) -> dict:
        r = self.s.request(method, f"{BASE}/api/v1/{path}", **kw)
        if not r.ok:
            raise RuntimeError(f"{method} {path} -> {r.status_code}: {r.text[:300]}")
        return r.json()

    def _find(self, kind: str, field: str, value: str) -> int | None:
        rows = self._call("GET", f"{kind}/", params={"q": "(page_size:100)"})["result"]
        return next((r["id"] for r in rows if r.get(field) == value), None)

    def database_id(self, name: str) -> int:
        return self._find("database", "database_name", name)

    def dataset(self, db: int, name: str, sql: str | None = None) -> int:
        """Physical dataset when sql is None, otherwise a virtual (SQL) dataset."""
        ds = self._find("dataset", "table_name", name)
        if ds is None:
            body = {"database": db, "schema": "public", "table_name": name}
            ds = self._call("POST", "dataset/", json=body | ({"sql": sql} if sql else {}))["id"]
        elif sql:
            self._call("PUT", f"dataset/{ds}", json={"sql": sql})
        self._call("PUT", f"dataset/{ds}/refresh")  # re-read columns after a SQL change
        return ds

    def chart(self, name: str, dataset: int, params: dict) -> int:
        body = {"slice_name": name, "viz_type": params["viz_type"], "datasource_id": dataset,
                "datasource_type": "table", "params": json.dumps(params | {"datasource": f"{dataset}__table"})}
        chart = self._find("chart", "slice_name", name)
        if chart is None:
            return self._call("POST", "chart/", json=body)["id"]
        self._call("PUT", f"chart/{chart}", json=body)
        return chart

    def dashboard(self, title: str, slug: str, position: dict, charts: list[int]) -> int:
        dash = self._find("dashboard", "dashboard_title", title)
        body = {"dashboard_title": title, "slug": slug, "published": True,
                "position_json": json.dumps(position)}
        if dash is None:
            dash = self._call("POST", "dashboard/", json=body)["id"]
        else:
            self._call("PUT", f"dashboard/{dash}", json=body)
        for chart in charts:  # the chart side owns the chart <-> dashboard link
            self._call("PUT", f"chart/{chart}", json={"dashboards": [dash]})
        return dash
