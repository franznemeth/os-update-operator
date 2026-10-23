"""kopf entrypoint: a timer per UpdatePlan drives reconcile(); state lives in the CR status."""
import datetime as dt
import json
import logging
import os
import threading
import urllib.request

import kopf
from prometheus_client import Counter, Gauge, start_http_server

from osupdate import reconcile as r
from osupdate.cluster import GROUP, PLURAL, VERSION, Cluster

RESUME = f"{GROUP}/resume"
PHASES = ("Idle", "Running", "Halted", "Completed")
# One lock + fresh reads from the API = at most one plan active at a time (single replica).
LOCK = threading.Lock()
log = logging.getLogger("osupdate")

PHASE = Gauge("osupdate_plan_phase", "1 for the plan's current phase", ["plan", "phase"])
NODES = Counter("osupdate_node_results_total", "Nodes finished per plan by result", ["plan", "result"])
cluster: Cluster


@kopf.on.startup()
def startup(settings: kopf.OperatorSettings, **_):
    global cluster
    settings.persistence.progress_storage = kopf.AnnotationsProgressStorage(prefix=GROUP)
    settings.persistence.diffbase_storage = kopf.AnnotationsDiffBaseStorage(prefix=GROUP)
    cluster = Cluster(os.environ["POD_NAMESPACE"], os.environ["OPERATOR_IMAGE"])
    start_http_server(int(os.environ.get("METRICS_PORT", "8080")))


@kopf.timer(GROUP, VERSION, PLURAL, interval=float(os.environ.get("TICK_SECONDS", "30")))
def tick(name, body, **_):
    with LOCK:
        plan = cluster.get_plan(name)
        status = plan.get("status") or {}
        if RESUME in (plan["metadata"].get("annotations") or {}):
            status = r.resume(status)
            cluster.remove_annotation(name, RESUME)
        other_active = any(p.get("status", {}).get("phase") in ("Running", "Halted")
                           for p in cluster.list_plans() if p["metadata"]["name"] != name)
        new, events = r.reconcile(name, plan["spec"], status, cluster, dt.datetime.now(dt.UTC), other_active)
        if new != (plan.get("status") or {}):
            cluster.set_plan_status(name, new)

    for phase in PHASES:
        PHASE.labels(name, phase).set(int(new.get("phase", "Idle") == phase))
    for type_, reason, message in events:
        kopf.event(body, type=type_, reason=reason, message=message)
        if reason == "NodeUpdated":
            NODES.labels(name, "updated").inc()
        if reason == "NodeUpToDate":
            NODES.labels(name, "uptodate").inc()
        if reason == "Halted":
            NODES.labels(name, "failed").inc()
        if reason in ("Halted", "Completed"):
            notify(plan["spec"].get("notify") or {}, name, reason, message)


def notify(cfg: dict, plan: str, reason: str, message: str):
    ref = cfg.get("webhookSecretRef")
    if not ref:
        return
    text = f"[os-update {plan}] {reason}: {message}"
    data = json.dumps({"text": text, "content": text, "plan": plan, "reason": reason, "message": message}).encode()
    try:
        url = cluster.read_secret(ref["name"], ref.get("key", "url"))
        urllib.request.urlopen(urllib.request.Request(url, data, {"Content-Type": "application/json"}), timeout=10)
    except Exception as e:  # a broken webhook must never break the update flow
        log.warning("webhook for plan %s failed: %s", plan, e)
