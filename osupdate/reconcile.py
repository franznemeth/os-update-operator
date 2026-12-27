"""Pure decision logic. reconcile() advances a plan by one step and returns the new status.

Per-node states: Pending -> [Checking ->] Draining -> Updating -> [Rebooting ->] Verifying -> Done
                                Checking -> UpToDate  (nothing to do: never cordoned)
Any failure marks the node Failed and the plan Halted: no new nodes start, in-flight
nodes finish, and the failed node stays cordoned until a human resumes the plan.
"""
import copy
import datetime as dt
import hashlib
import math
import re

from croniter import croniter

from osupdate import scripts

# ponytail: Checking takes a budget slot although the node stays schedulable, so checks run
# maxUnavailable at a time. Fine for small clusters; give checks their own concurrency if slow.
ACTIVE = ("Checking", "Draining", "Updating", "Rebooting", "Verifying")
FINISHED = ("Done", "UpToDate", "Skipped")
_UNITS = {"s": 1, "m": 60, "h": 3600, "d": 86400}


def parse_duration(s: str) -> dt.timedelta:
    if not re.fullmatch(r"(\d+[smhd])+", s):
        raise ValueError(f"invalid duration {s!r}, expected e.g. 15m or 1h30m")
    return dt.timedelta(seconds=sum(int(n) * _UNITS[u] for n, u in re.findall(r"(\d+)([smhd])", s)))


def max_unavailable(value, total: int) -> int:
    if isinstance(value, str) and value.endswith("%"):
        return max(1, math.floor(total * int(value[:-1]) / 100))
    return int(value)


def current_slot(schedule: str, window: dt.timedelta, now: dt.datetime):
    """The cron fire time whose maintenance window contains now, or None. Schedules are UTC."""
    prev = croniter(schedule, now).get_prev(dt.datetime)
    return prev if now < prev + window else None


def is_ready(node: dict) -> bool:
    return any(c["type"] == "Ready" and c["status"] == "True" for c in node.get("status", {}).get("conditions") or [])


def is_unavailable(node: dict) -> bool:
    return not is_ready(node) or bool(node.get("spec", {}).get("unschedulable"))


def is_control_plane(node: dict) -> bool:
    return "node-role.kubernetes.io/control-plane" in (node["metadata"].get("labels") or {})


def job_name(plan: str, node: str, run: str, attempt: int, kind: str) -> str:
    return f"osupdate-{kind}-" + hashlib.sha1(f"{plan}/{node}/{run}/{attempt}".encode()).hexdigest()[:12]


def resume(status: dict) -> dict:
    status = copy.deepcopy(status)
    if status.get("phase") != "Halted":
        return status
    for ns in status["nodes"].values():
        if ns["state"] == "Failed":
            ns.update(state="Pending", attempt=ns.get("attempt", 0) + 1, message="retrying after resume")
            ns.pop("cordonedAt", None)
    status["phase"] = "Running"
    status.pop("haltReason", None)
    return status


def reconcile(plan: str, spec: dict, status: dict, cluster, now: dt.datetime, other_active: bool):
    """Returns (new_status, events) where events are (type, reason, message) tuples."""
    status = copy.deepcopy(status or {})
    events = []
    phase = status.get("phase", "Idle")
    slot = current_slot(spec["schedule"], parse_duration(spec["window"]), now)
    can_start = slot is not None and not spec.get("paused") and phase != "Halted"

    if phase not in ("Running", "Halted"):
        if not can_start or other_active or status.get("slot") == slot.isoformat():
            return status, events
        # Control-plane nodes go last, so a bad update halts on a worker first.
        selected = sorted(cluster.list_nodes(spec.get("nodeSelector") or {}),
                          key=lambda n: (is_control_plane(n), n["metadata"]["name"]))
        names = [n["metadata"]["name"] for n in selected]
        status = {"phase": "Running", "slot": slot.isoformat(), "startedAt": now.isoformat(),
                  "nodes": {n: {"state": "Pending", "attempt": 0} for n in names}}
        events.append(("Normal", "Started", f"updating {len(names)} nodes"))

    nodes = status["nodes"]
    for name, ns in nodes.items():
        if ns["state"] not in ACTIVE:
            continue
        error = _step(plan, status["slot"], name, ns, spec, cluster, now)
        if error:
            ns.update(state="Failed", message=error, since=now.isoformat())
            status.update(phase="Halted", haltReason=f"{name}: {error}")
            events.append(("Warning", "Halted", f"{name}: {error}"))
        elif ns["state"] == "Done":
            events.append(("Normal", "NodeUpdated", name))
        elif ns["state"] == "UpToDate":
            events.append(("Normal", "NodeUpToDate", name))

    if can_start and status["phase"] == "Running":
        selected = cluster.list_nodes(spec.get("nodeSelector") or {})
        existing = {n["metadata"]["name"] for n in selected}
        down = {n["metadata"]["name"] for n in selected if is_unavailable(n)}
        down |= {n for n, ns in nodes.items() if ns["state"] in ACTIVE}
        free = max_unavailable(spec["maxUnavailable"], len(selected)) - len(down)
        for name, ns in nodes.items():
            if ns["state"] != "Pending":
                continue
            if name not in existing:
                ns.update(state="Skipped", message="node no longer selected or deleted")
                continue
            # A resumed node is still cordoned from its failed attempt: it is already counted
            # as down, so retrying it costs no extra budget.
            retry = ns.get("attempt", 0) > 0 and name in down
            if retry or (free > 0 and name not in down):
                first = "Checking" if scripts.check_script(spec["update"], spec["reboot"]) else "Draining"
                ns.update(state=first, since=now.isoformat())
                free -= not retry

    states = [ns["state"] for ns in nodes.values()]
    if status["phase"] == "Running":
        if all(s in FINISHED for s in states):
            status.update(phase="Completed", message=f"{len(states)} nodes processed", finishedAt=now.isoformat())
            events.append(("Normal", "Completed", status["message"]))
        elif slot is None and not any(s in ACTIVE for s in states):
            pending = states.count("Pending")
            status.update(phase="Idle", message=f"window closed with {pending} nodes not updated")
            events.append(("Normal", "WindowClosed", status["message"]))
    return status, events


def _step(plan, run, name, ns, spec, cluster, now):
    """Advance one in-flight node. Returns an error message to halt the plan, else None."""
    node = cluster.get_node(name)
    if node is None:
        return "node was deleted during update"
    job = lambda kind: job_name(plan, name, run, ns.get("attempt", 0), kind)
    elapsed = now - dt.datetime.fromisoformat(ns["since"])
    health_timeout = spec["health"]["timeout"]

    def move(state):
        ns.update(state=state, since=now.isoformat())

    if ns["state"] == "Checking":
        cluster.create_job(job("check"), name, plan, scripts.check_script(spec["update"], spec["reboot"]), mode="check")
        result = cluster.job_result(job("check"))
        if result is None:
            return None
        ok, message = result
        if not ok:
            return f"update check failed: {message}"
        if message == "up-to-date":
            move("UpToDate")
            return None
        move("Draining")

    if ns["state"] == "Draining":
        if spec["drain"].get("enabled", True):
            cluster.cordon(name, True)
            # Pods created after the cordon bypass it (spec.nodeName, or tolerating the taint) and
            # would come back forever; like kubectl drain, only wait for the ones already there.
            cordoned = ns.setdefault("cordonedAt", now.isoformat())
            if cluster.drain(name, dt.datetime.fromisoformat(cordoned)) > 0:
                if elapsed > parse_duration(spec["drain"]["timeout"]):
                    return f"drain did not finish within {spec['drain']['timeout']}"
                return None
        move("Updating")

    if ns["state"] == "Updating":
        # Idempotent: AlreadyExists is ignored, a lost job gets recreated.
        cluster.create_job(job("update"), name, plan, scripts.update_script(spec["update"]), mode="update")
        result = cluster.job_result(job("update"))
        if result is None:
            return None
        ok, message = result
        if not ok:
            return f"update job failed: {message}"
        ns["deadline"] = (now + parse_duration(health_timeout)).isoformat()
        policy = spec["reboot"]
        if policy == "Always" or (policy == "IfRequired" and message.strip() == "reboot-required"):
            ns.update(bootId=node["status"]["nodeInfo"]["bootID"], rebootStartedAt=now.isoformat())
            cluster.create_job(job("reboot"), name, plan, scripts.REBOOT)
            move("Rebooting")
            return None
        move("Verifying")

    if now > dt.datetime.fromisoformat(ns["deadline"]):
        return f"not healthy within {health_timeout} (stuck in {ns['state']})"

    if ns["state"] == "Rebooting":
        if node["status"]["nodeInfo"]["bootID"] == ns["bootId"] or not is_ready(node):
            return None
        move("Verifying")

    # Verifying. After a reboot, only count DaemonSet pods that became Ready after it started,
    # so stale pre-reboot pod status can't pass the check.
    rebooted = ns.get("rebootStartedAt")
    if not is_ready(node) or not cluster.daemonset_pods_ready(name, dt.datetime.fromisoformat(rebooted) if rebooted else None):
        return None
    if spec["health"].get("command"):
        cluster.create_job(job("health"), name, plan, spec["health"]["command"])
        result = cluster.job_result(job("health"))
        if result is None:
            return None
        if not result[0]:
            return f"health check failed: {result[1]}"
    cluster.cordon(name, False)
    move("Done")
    return None
