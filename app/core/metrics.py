"""Minimal Prometheus exposition — no extra dependency.

HTTP: request counter + latency histogram per (method, route template, status class).
Dispatch: worker counters, queue depth, online riders, surge factor (gauges read at scrape time).
"""
import time
from collections import defaultdict

from fastapi import FastAPI, Request
from fastapi.responses import PlainTextResponse

BUCKETS = (0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5)


class HttpMetrics:
    def __init__(self):
        self.count = defaultdict(int)
        self.hist = defaultdict(lambda: [0] * (len(BUCKETS) + 1))
        self.sum = defaultdict(float)

    def observe(self, method: str, route: str, status: int, seconds: float) -> None:
        key = (method, route, f"{status // 100}xx")
        self.count[key] += 1
        self.sum[key[:2]] += seconds
        h = self.hist[key[:2]]
        for i, b in enumerate(BUCKETS):
            if seconds <= b:
                h[i] += 1
        h[-1] += 1  # +Inf


def _labels(**kw) -> str:
    return "{" + ",".join(f'{k}="{v}"' for k, v in kw.items()) + "}"


def install_metrics(app: FastAPI, get_container) -> None:
    m = HttpMetrics()

    @app.middleware("http")
    async def _measure(request: Request, call_next):
        start = time.perf_counter()
        resp = await call_next(request)
        route = request.scope.get("route")
        path = getattr(route, "path", "unmatched")
        if "/track" not in path:  # SSE streams are long-lived; don't skew latency
            m.observe(request.method, path, resp.status_code, time.perf_counter() - start)
        return resp

    @app.get("/metrics", include_in_schema=False)
    async def metrics():
        c = get_container()
        lines = ["# TYPE http_requests_total counter"]
        for (meth, route, cls), n in sorted(m.count.items()):
            lines.append(f"http_requests_total{_labels(method=meth, route=route, status=cls)} {n}")
        lines.append("# TYPE http_request_duration_seconds histogram")
        for (meth, route), h in sorted(m.hist.items()):
            for b, n in zip(BUCKETS, h):
                lines.append(f"http_request_duration_seconds_bucket{_labels(method=meth, route=route, le=b)} {n}")
            lines.append(f"http_request_duration_seconds_bucket{_labels(method=meth, route=route, le='+Inf')} {h[-1]}")
            lines.append(f"http_request_duration_seconds_count{_labels(method=meth, route=route)} {h[-1]}")
            lines.append(f"http_request_duration_seconds_sum{_labels(method=meth, route=route)} {m.sum[(meth, route)]:.6f}")
        if c:
            for k, v in c.worker.stats.items():
                lines += [f"# TYPE dispatch_{k}_total counter", f"dispatch_{k}_total {v}"]
            lines += ["# TYPE dispatch_queue_depth gauge", f"dispatch_queue_depth {await c.dispatch.queue.depth()}",
                      "# TYPE riders_online gauge", f"riders_online {await c.dispatch.loc.online_count()}",
                      "# TYPE dispatch_surge_factor gauge", f"dispatch_surge_factor {await c.dispatch.surge_factor():.4f}"]
        return PlainTextResponse("\n".join(lines) + "\n", media_type="text/plain; version=0.0.4")
