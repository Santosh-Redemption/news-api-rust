#!/usr/bin/env python3
"""Side-by-side live parity diff runner: Python FastAPI vs news-api-rust.

Uses Python 3 stdlib only (no third-party dependencies).
Compares HTTP status, required headers, JSON key sets/types/order/values,
conditional GET (304), CORS headers/preflight, error envelopes, and SSE framing
across all 15 routes against the same ParadeDB instance.
"""

from __future__ import annotations

import argparse
import base64
import http.client
import json
import math
import re
import sys
import urllib.error
import urllib.parse
import urllib.request
from typing import Any

BST_ISO_RE = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\+06:00$")
VOLATILE_KEYS = {"generated_at"}


def http_request(
    base_url: str,
    method: str,
    path: str,
    *,
    headers: dict[str, str] | None = None,
    body: bytes | None = None,
    timeout: float = 15.0,
) -> tuple[int, dict[str, str], bytes]:
    url = base_url.rstrip("/") + path
    req = urllib.request.Request(url, data=body, method=method, headers=headers or {})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            hdrs = {k.lower(): v for k, v in resp.headers.items()}
            return resp.status, hdrs, resp.read()
    except urllib.error.HTTPError as exc:
        hdrs = {k.lower(): v for k, v in exc.headers.items()}
        return exc.code, hdrs, exc.read()


def sse_probe(
    base_url: str,
    path: str,
    headers: dict[str, str] | None = None,
    max_bytes: int = 4096,
    timeout: float = 2.0,
) -> tuple[int, dict[str, str], str]:
    parsed = urllib.parse.urlparse(base_url.rstrip("/") + path)
    conn_cls = (
        http.client.HTTPSConnection
        if parsed.scheme == "https"
        else http.client.HTTPConnection
    )
    target = parsed.path + (f"?{parsed.query}" if parsed.query else "")
    conn = conn_cls(parsed.hostname, parsed.port, timeout=timeout)
    try:
        conn.request("GET", target, headers=headers or {})
        resp = conn.getresponse()
        hdrs = {k.lower(): v for k, v in resp.getheaders()}
        chunks: list[bytes] = []
        total = 0
        try:
            while total < max_bytes:
                data = resp.read1(1024)
                if not data:
                    break
                chunks.append(data)
                total += len(data)
                if b": connected\n\n" in b"".join(chunks):
                    break
        except TimeoutError:
            pass
        return resp.status, hdrs, b"".join(chunks).decode("utf-8", errors="replace")
    finally:
        conn.close()


def decode_b64url_json(token: str) -> Any | None:
    try:
        padded = token + "=" * ((4 - len(token) % 4) % 4)
        raw = base64.urlsafe_b64decode(padded.encode("ascii"))
        return json.loads(raw.decode("utf-8"))
    except Exception:
        return None


def diff_json(a: Any, b: Any, path: str = "$") -> list[str]:
    diffs: list[str] = []
    if type(a) is not type(b):
        # Treat Python int vs float only if both are numeric and not bool
        if (
            isinstance(a, (int, float))
            and not isinstance(a, bool)
            and isinstance(b, (int, float))
            and not isinstance(b, bool)
            and math.isclose(float(a), float(b), rel_tol=1e-9, abs_tol=1e-6)
        ):
            return diffs
        diffs.append(f"{path}: type mismatch py={type(a).__name__}({a!r}) vs rs={type(b).__name__}({b!r})")
        return diffs

    if isinstance(a, dict):
        ak = set(a.keys())
        bk = set(b.keys())
        if ak != bk:
            only_py = sorted(ak - bk)
            only_rs = sorted(bk - ak)
            if only_py:
                diffs.append(f"{path}: keys only in py: {only_py}")
            if only_rs:
                diffs.append(f"{path}: keys only in rs: {only_rs}")
        for k in sorted(ak & bk):
            if k in VOLATILE_KEYS:
                if not (isinstance(a[k], str) and BST_ISO_RE.match(a[k])):
                    diffs.append(f"{path}.{k}: py not BST ISO: {a[k]!r}")
                if not (isinstance(b[k], str) and BST_ISO_RE.match(b[k])):
                    diffs.append(f"{path}.{k}: rs not BST ISO: {b[k]!r}")
                continue
            if k == "next_cursor" and isinstance(a[k], str) and isinstance(b[k], str):
                ca = decode_b64url_json(a[k])
                cb = decode_b64url_json(b[k])
                if ca is not None and cb is not None:
                    diffs.extend(diff_json(ca, cb, f"{path}.next_cursor(decoded)"))
                    continue
            diffs.extend(diff_json(a[k], b[k], f"{path}.{k}"))
    elif isinstance(a, list):
        if len(a) != len(b):
            diffs.append(f"{path}: len mismatch py={len(a)} vs rs={len(b)}")
        for i, (xa, xb) in enumerate(zip(a, b)):
            diffs.extend(diff_json(xa, xb, f"{path}[{i}]"))
    elif isinstance(a, float):
        if not math.isclose(a, b, rel_tol=1e-9, abs_tol=1e-6):
            diffs.append(f"{path}: float mismatch py={a!r} vs rs={b!r}")
    elif a != b:
        diffs.append(f"{path}: value mismatch py={a!r} vs rs={b!r}")
    return diffs


def check_header_exact(
    hdr_name: str, py_h: dict[str, str], rs_h: dict[str, str]
) -> list[str]:
    pv = py_h.get(hdr_name)
    rv = rs_h.get(hdr_name)
    if pv != rv:
        return [f"header '{hdr_name}': py={pv!r} vs rs={rv!r}"]
    return []


def check_query_time_header(py_h: dict[str, str], rs_h: dict[str, str]) -> list[str]:
    diffs: list[str] = []
    for label, hdrs in (("py", py_h), ("rs", rs_h)):
        val = hdrs.get("x-query-time")
        if not val or not BST_ISO_RE.match(val):
            diffs.append(f"header 'x-query-time' ({label}) invalid: {val!r}")
    return diffs


def main() -> int:
    parser = argparse.ArgumentParser(description="Live parity diff: Python vs Rust API")
    parser.add_argument("--py-url", default="http://127.0.0.1:8001")
    parser.add_argument("--rs-url", default="http://127.0.0.1:8002")
    parser.add_argument("--admin-key", default="parity-test-secret")
    args = parser.parse_args()

    py_url = args.py_url
    rs_url = args.rs_url
    failures: list[tuple[str, list[str]]] = []
    passed = 0

    def record(name: str, diffs: list[str]) -> None:
        nonlocal passed
        if diffs:
            failures.append((name, diffs))
            print(f"[DIFF] {name}")
            for d in diffs[:10]:
                print(f"       - {d}")
            if len(diffs) > 10:
                print(f"       ... and {len(diffs) - 10} more")
        else:
            passed += 1
            print(f"[PASS] {name}")

    def compare_json(
        name: str,
        path: str,
        *,
        method: str = "GET",
        headers: dict[str, str] | None = None,
        body: bytes | None = None,
        check_cache_control: bool = False,
        check_etag_304: bool = False,
        check_x_query_time: bool = False,
        check_cors: bool = False,
    ) -> tuple[Any, dict[str, str]]:
        ps, ph, pb = http_request(py_url, method, path, headers=headers, body=body)
        rs, rh, rb = http_request(rs_url, method, path, headers=headers, body=body)
        diffs: list[str] = []
        if ps != rs:
            diffs.append(f"status mismatch py={ps} vs rs={rs}")
        if check_cache_control:
            diffs.extend(check_header_exact("cache-control", ph, rh))
        if check_x_query_time:
            diffs.extend(check_query_time_header(ph, rh))
        if check_cors:
            diffs.extend(check_header_exact("access-control-allow-origin", ph, rh))
            diffs.extend(check_header_exact("access-control-allow-credentials", ph, rh))
            py_exp = {
                t.strip().lower()
                for t in ph.get("access-control-expose-headers", "").split(",")
                if t.strip()
            }
            rs_exp = {
                t.strip().lower()
                for t in rh.get("access-control-expose-headers", "").split(",")
                if t.strip()
            }
            if py_exp != rs_exp:
                diffs.append(
                    f"header 'access-control-expose-headers': "
                    f"py={ph.get('access-control-expose-headers')!r} vs "
                    f"rs={rh.get('access-control-expose-headers')!r}"
                )
        pj = None
        try:
            pj = json.loads(pb.decode("utf-8"))
            rj = json.loads(rb.decode("utf-8"))
            diffs.extend(diff_json(pj, rj))
        except Exception as exc:
            diffs.append(f"JSON decode failed: {exc} | py={pb[:200]!r} | rs={rb[:200]!r}")

        if check_etag_304 and ps == 200 and rs == 200:
            py_etag = ph.get("etag")
            rs_etag = rh.get("etag")
            if not py_etag or not rs_etag:
                diffs.append(f"missing ETag: py={py_etag!r} rs={rs_etag!r}")
            else:
                h_py = dict(headers or {}, **{"If-None-Match": f"W/{py_etag}"})
                h_rs = dict(headers or {}, **{"If-None-Match": f"W/{rs_etag}"})
                ps3, ph3, pb3 = http_request(py_url, "GET", path, headers=h_py)
                rs3, rh3, rb3 = http_request(rs_url, "GET", path, headers=h_rs)
                if ps3 != 304 or rs3 != 304:
                    diffs.append(f"304 check failed: py={ps3} rs={rs3}")
                if pb3 or rb3:
                    diffs.append(f"304 body not empty: py={len(pb3)}B rs={len(rb3)}B")
                if check_x_query_time:
                    diffs.extend(check_query_time_header(ph3, rh3))

        record(name, diffs)
        return pj, ph

    # 1. Health + CORS + OPTIONS preflight
    compare_json(
        "GET /health + CORS",
        "/health",
        headers={"Origin": "http://localhost:3000"},
        check_cors=True,
    )
    ps, ph, _ = http_request(
        py_url,
        "OPTIONS",
        "/api/v1/pins",
        headers={
            "Origin": "http://localhost:3000",
            "Access-Control-Request-Method": "GET",
            "Access-Control-Request-Headers": "If-None-Match,Authorization",
        },
    )
    rs, rh, _ = http_request(
        rs_url,
        "OPTIONS",
        "/api/v1/pins",
        headers={
            "Origin": "http://localhost:3000",
            "Access-Control-Request-Method": "GET",
            "Access-Control-Request-Headers": "If-None-Match,Authorization",
        },
    )
    odiffs: list[str] = []
    if ps != rs:
        odiffs.append(f"status py={ps} rs={rs}")
    odiffs.extend(check_header_exact("access-control-allow-origin", ph, rh))
    odiffs.extend(check_header_exact("access-control-allow-credentials", ph, rh))
    record("OPTIONS /api/v1/pins preflight", odiffs)

    # 2. Discover sample IDs dynamically from Python API
    clusters_data, _ = compare_json(
        "GET /api/v1/news/clusters (default)",
        "/api/v1/news/clusters?limit=5",
        check_cache_control=True,
        check_etag_304=True,
    )
    sample_cluster_id = None
    sample_district_id = None
    sample_date = "2026-11-26"
    if isinstance(clusters_data, dict) and clusters_data.get("items"):
        first = clusters_data["items"][0]
        sample_cluster_id = first["id"]
        sample_date = clusters_data.get("date", sample_date)
        for item in clusters_data["items"]:
            if item.get("district_id"):
                sample_district_id = item["district_id"]
                break

    alerts_data, _ = compare_json(
        "GET /api/v1/alerts (default)",
        "/api/v1/alerts?limit=10",
        check_cache_control=True,
        check_etag_304=True,
    )
    sample_alert_id = None
    if isinstance(alerts_data, dict) and alerts_data.get("items"):
        sample_alert_id = alerts_data["items"][0]["id"]

    events_data, _ = compare_json(
        "GET /api/v1/news/events (default)",
        "/api/v1/news/events",
        check_cache_control=True,
        check_etag_304=True,
    )
    sample_event_id = None
    if isinstance(events_data, dict):
        if events_data.get("spotlight_event"):
            sample_event_id = events_data["spotlight_event"]["id"]
        elif events_data.get("other_active_events"):
            sample_event_id = events_data["other_active_events"][0]["id"]
        elif events_data.get("recent_events"):
            sample_event_id = events_data["recent_events"][0]["id"]

    # 3. Pins overlay (news + alerts)
    compare_json(
        "GET /api/v1/pins (news day_slice 2026-11-26)",
        "/api/v1/pins?overlay=news&date=2026-11-26&mode=day_slice",
        check_cache_control=True,
        check_etag_304=True,
    )
    compare_json(
        "GET /api/v1/pins (news travel_alerts_only)",
        "/api/v1/pins?overlay=news&date=2026-11-26&mode=day_slice&travel_alerts_only=true",
        check_cache_control=True,
    )
    compare_json(
        "GET /api/v1/pins (news district BD3093)",
        "/api/v1/pins?overlay=news&date=2026-11-26&mode=day_slice&district_id=BD3093",
        check_cache_control=True,
    )
    compare_json(
        "GET /api/v1/pins (news empty day)",
        "/api/v1/pins?overlay=news&date=2026-01-01&mode=day_slice",
    )
    compare_json(
        "GET /api/v1/pins (alerts overlay)",
        "/api/v1/pins?overlay=alerts&mode=day_slice",
        check_cache_control=True,
        check_etag_304=True,
    )
    compare_json("GET /api/v1/pins (invalid overlay 400)", "/api/v1/pins?overlay=bogus")
    compare_json(
        "GET /api/v1/pins (invalid date 400)", "/api/v1/pins?overlay=news&date=not-a-date"
    )

    # 4. Pin detail & Alert detail
    if sample_cluster_id:
        compare_json(
            f"GET /api/v1/pins/news/{{id}}",
            f"/api/v1/pins/news/{sample_cluster_id}",
            check_cache_control=True,
            check_etag_304=True,
        )
    compare_json("GET /api/v1/pins/news/bad-id (400)", "/api/v1/pins/news/not-a-uuid")
    compare_json(
        "GET /api/v1/pins/news/missing (404)",
        "/api/v1/pins/news/00000000-0000-0000-0000-000000000000",
    )
    compare_json("GET /api/v1/alerts (invalid category 400)", "/api/v1/alerts?category=volcano")
    if sample_alert_id:
        compare_json(
            f"GET /api/v1/alerts/{{id}}",
            f"/api/v1/alerts/{sample_alert_id}",
            check_cache_control=True,
            check_etag_304=True,
        )
    compare_json("GET /api/v1/alerts/bad-id (400)", "/api/v1/alerts/not-a-uuid")
    compare_json(
        "GET /api/v1/alerts/missing (404)",
        "/api/v1/alerts/00000000-0000-0000-0000-000000000000",
    )

    # 5. Search v2.4
    compare_json(
        "GET /api/v1/news/search (EN, claims=false)",
        "/api/v1/news/search?q=Dhaka&from=2026-11-20&to=2026-11-26&include_claims=false",
        check_cache_control=True,
        check_etag_304=True,
        check_x_query_time=True,
    )
    bn_q = urllib.parse.urlencode(
        {"q": "ঢাকা", "from": "2026-11-20", "to": "2026-11-26", "include_claims": "true"}
    )
    compare_json(
        "GET /api/v1/news/search (BN, claims=true)",
        f"/api/v1/news/search?{bn_q}",
        check_cache_control=True,
        check_x_query_time=True,
    )
    alt_q = urllib.parse.urlencode(
        {
            "q": "Dhaka",
            "q_alt": "ঢাকা",
            "from": "2026-11-20",
            "to": "2026-11-26",
            "sort": "recent",
            "limit": "3",
        }
    )
    compare_json(
        "GET /api/v1/news/search (q_alt + sort=recent)",
        f"/api/v1/news/search?{alt_q}",
        check_x_query_time=True,
    )
    punct_q = urllib.parse.urlencode(
        {"q": "!!!???", "from": "2026-11-20", "to": "2026-11-26"}
    )
    compare_json(
        "GET /api/v1/news/search (punctuation BM25 fallback)",
        f"/api/v1/news/search?{punct_q}",
        check_x_query_time=True,
    )
    compare_json(
        "GET /api/v1/news/search (invalid geo 400)",
        "/api/v1/news/search?q=Dhaka&district_id=BD9999&from=2026-11-20&to=2026-11-26",
    )
    compare_json(
        "GET /api/v1/news/search (inverted dates 400)",
        "/api/v1/news/search?q=Dhaka&from=2026-11-26&to=2026-11-20",
    )

    # 6. Clusters + pagination modes + trace
    for sort_mode in ("newest", "oldest", "corroboration", "sources"):
        page1, _ = compare_json(
            f"GET /api/v1/news/clusters (sort={sort_mode} p1)",
            f"/api/v1/news/clusters?content_type=news&limit=2&sort={sort_mode}",
            check_cache_control=True,
        )
        if isinstance(page1, dict) and page1.get("next_cursor"):
            cur = urllib.parse.quote(page1["next_cursor"], safe="")
            compare_json(
                f"GET /api/v1/news/clusters (sort={sort_mode} p2)",
                f"/api/v1/news/clusters?content_type=news&limit=2&sort={sort_mode}&cursor={cur}",
            )
    rrf_p1, _ = compare_json(
        "GET /api/v1/news/clusters (q=Dhaka relevance p1)",
        "/api/v1/news/clusters?q=Dhaka&from=2026-11-20&to=2026-11-26&limit=2&sort=relevance",
        check_cache_control=True,
    )
    if isinstance(rrf_p1, dict) and rrf_p1.get("next_cursor"):
        cur = urllib.parse.quote(rrf_p1["next_cursor"], safe="")
        compare_json(
            "GET /api/v1/news/clusters (q=Dhaka relevance p2)",
            f"/api/v1/news/clusters?q=Dhaka&from=2026-11-20&to=2026-11-26&limit=2&sort=relevance&cursor={cur}",
        )
    compare_json(
        "GET /api/v1/news/clusters (invalid cursor 400)",
        "/api/v1/news/clusters?cursor=not-a-valid-cursor",
    )

    if sample_cluster_id:
        compare_json(
            f"GET /api/v1/news/clusters/{{id}}/trace",
            f"/api/v1/news/clusters/{sample_cluster_id}/trace",
            check_cache_control=True,
            check_etag_304=True,
        )
    compare_json(
        "GET /api/v1/news/clusters/bad-id/trace (400)",
        "/api/v1/news/clusters/not-a-uuid/trace",
    )
    compare_json(
        "GET /api/v1/news/clusters/missing/trace (404)",
        "/api/v1/news/clusters/00000000-0000-0000-0000-000000000000/trace",
    )

    # 7. Facets & Filter Options
    compare_json(
        "GET /api/v1/news/facets (default)",
        "/api/v1/news/facets",
        check_cache_control=True,
        check_etag_304=True,
    )
    compare_json(
        "GET /api/v1/news/facets (q=Dhaka)",
        "/api/v1/news/facets?q=Dhaka&from=2026-11-20&to=2026-11-26",
        check_cache_control=True,
    )
    compare_json(
        "GET /api/v1/news/filter-options (default)",
        "/api/v1/news/filter-options",
        check_cache_control=True,
        check_etag_304=True,
    )
    compare_json(
        "GET /api/v1/news/filter-options (include_upazilas=true)",
        "/api/v1/news/filter-options?include_upazilas=true",
        check_cache_control=True,
    )
    compare_json(
        "GET /api/v1/news/filter-options (invalid district 400)",
        "/api/v1/news/filter-options?district_id=BD9999",
    )

    # 8. Developing events (public)
    compare_json(
        "GET /api/v1/news/events (include_recent=true)",
        "/api/v1/news/events?include_recent=true",
        check_cache_control=True,
    )
    compare_json(
        "GET /api/v1/news/events (tier=crisis)",
        "/api/v1/news/events?tier=crisis",
    )
    compare_json(
        "GET /api/v1/news/events (invalid tier 400)",
        "/api/v1/news/events?tier=bogus",
    )
    if sample_event_id:
        compare_json(
            f"GET /api/v1/news/events/{{id}}",
            f"/api/v1/news/events/{sample_event_id}",
            check_cache_control=True,
            check_etag_304=True,
        )
    compare_json("GET /api/v1/news/events/bad-id (400)", "/api/v1/news/events/not-a-uuid")
    compare_json(
        "GET /api/v1/news/events/missing (404)",
        "/api/v1/news/events/00000000-0000-0000-0000-000000000000",
    )

    # 9. Admin endpoints (auth & validation errors without mutating DB)
    compare_json(
        "POST /api/v1/admin/news/events (wrong key 401)",
        "/api/v1/admin/news/events",
        method="POST",
        headers={"Authorization": "Bearer wrong-key", "Content-Type": "application/json"},
        body=b"{}",
    )
    compare_json(
        "PATCH /api/v1/admin/news/events/{missing} (wrong key 401)",
        "/api/v1/admin/news/events/00000000-0000-0000-0000-000000000000",
        method="PATCH",
        headers={"Authorization": "Bearer wrong-key", "Content-Type": "application/json"},
        body=b"{}",
    )
    compare_json(
        "PATCH /api/v1/admin/news/events/{missing} (valid key 404)",
        "/api/v1/admin/news/events/00000000-0000-0000-0000-000000000000",
        method="PATCH",
        headers={
            "Authorization": f"Bearer {args.admin_key}",
            "Content-Type": "application/json",
        },
        body=b'{"is_pinned_spotlight": true}',
    )

    # 10. SSE Stream
    compare_json(
        "GET /api/v1/events/stream (invalid channel 400)",
        "/api/v1/events/stream?channels=bogus:chan",
    )
    ps, ph, pbody = sse_probe(py_url, "/api/v1/events/stream?channels=events:developing")
    rs, rh, rbody = sse_probe(rs_url, "/api/v1/events/stream?channels=events:developing")
    sdiffs: list[str] = []
    if ps != rs:
        sdiffs.append(f"status py={ps} rs={rs}")
    for hdr in ("content-type", "cache-control", "x-accel-buffering"):
        pv = ph.get(hdr, "").lower()
        rv = rh.get(hdr, "").lower()
        if pv != rv:
            sdiffs.append(f"header '{hdr}': py={pv!r} vs rs={rv!r}")
    if not pbody.startswith(": connected\n\n"):
        sdiffs.append(f"py missing ': connected' preamble: {pbody[:80]!r}")
    if not rbody.startswith(": connected\n\n"):
        sdiffs.append(f"rs missing ': connected' preamble: {rbody[:80]!r}")
    record("GET /api/v1/events/stream (headers + : connected)", sdiffs)

    # 11. Unknown path 404 envelope
    compare_json("GET /api/v1/does-not-exist (404)", "/api/v1/does-not-exist")

    print()
    print(f"Summary: {passed} passed, {len(failures)} diffs")
    if sample_district_id or sample_date:
        print(f"(discovered cluster={sample_cluster_id}, district={sample_district_id}, alert={sample_alert_id}, event={sample_event_id})")
    return 0 if not failures else 1


if __name__ == "__main__":
    sys.exit(main())
