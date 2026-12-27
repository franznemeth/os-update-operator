import datetime as dt

import pytest

from osupdate import reconcile as r
from osupdate import scripts
from osupdate.cluster import created_by, evictable, pod_ready_since, selector_string

T0 = dt.datetime(2026, 10, 25, 3, 0, 30, tzinfo=dt.UTC)  # 30s into a Sunday 03:00 window

SPEC = {
    "schedule": "0 3 * * SUN", "window": "4h", "maxUnavailable": 1, "paused": False,
    "update": {"preset": "none", "commands": []},  # no check step; see test_check_* for that
    "reboot": "IfRequired", "drain": {"timeout": "15m"}, "health": {"timeout": "15m", "command": ""},
}


def node(name, ready=True, unschedulable=False, boot="b1"):
    return {"metadata": {"name": name}, "spec": {"unschedulable": unschedulable},
            "status": {"conditions": [{"type": "Ready", "status": str(ready)}], "nodeInfo": {"bootID": boot}}}


class FakeCluster:
    def __init__(self, *names):
        self.nodes = {n: node(n) for n in names}
        self.jobs = {}          # name -> (kind, node)
        self.results = {}       # name -> (ok, message)
        self.pods_left = 0
        self.ds_ready = True

    def list_nodes(self, sel): return list(self.nodes.values())
    def get_node(self, name): return self.nodes.get(name)
    def cordon(self, name, on): self.nodes[name]["spec"]["unschedulable"] = on
    def drain(self, name, cordoned): return self.pods_left
    def daemonset_pods_ready(self, name, since): return self.ds_ready
    def job_result(self, name): return self.results.get(name)

    def create_job(self, name, node, plan, script, mode="run"):
        self.jobs.setdefault(name, (script, node))

    def finish(self, node_name, ok=True, message=""):
        for name, (_, n) in self.jobs.items():
            if n == node_name and name not in self.results:
                self.results[name] = (ok, message)


def run(c, status=None, spec=SPEC, now=T0, other=False):
    return r.reconcile("p", spec, status, c, now, other)


def states(status):
    return {n: s["state"] for n, s in status["nodes"].items()}


def test_happy_path_with_reboot_one_node_at_a_time():
    c = FakeCluster("a", "b")
    s, ev = run(c)
    assert s["phase"] == "Running" and states(s) == {"a": "Draining", "b": "Pending"}
    assert ev[0][1] == "Started"

    s, _ = run(c, s)  # drained -> update job created
    assert states(s)["a"] == "Updating" and c.nodes["a"]["spec"]["unschedulable"]
    c.finish("a", message="reboot-required\n")
    s, _ = run(c, s)
    assert states(s)["a"] == "Rebooting" and s["nodes"]["a"]["bootId"] == "b1"

    s, _ = run(c, s)  # same boot id: still rebooting
    assert states(s)["a"] == "Rebooting"
    c.nodes["a"] = node("a", unschedulable=True, boot="b2")
    s, ev = run(c, s)
    assert states(s) == {"a": "Done", "b": "Draining"}
    assert not c.nodes["a"]["spec"]["unschedulable"] and ("Normal", "NodeUpdated", "a") in ev

    s, _ = run(c, s)
    c.finish("b")  # no reboot needed
    s, ev = run(c, s)
    assert s["phase"] == "Completed" and states(s) == {"a": "Done", "b": "Done"}

    s2, _ = run(c, s, now=T0 + dt.timedelta(hours=1))  # same window: no rerun
    assert s2 == s


def test_budget_counts_nodes_that_are_already_down():
    c = FakeCluster("a", "b", "c")
    c.nodes["c"] = node("c", ready=False)
    s, _ = run(c)
    assert states(s) == {"a": "Pending", "b": "Pending", "c": "Pending"}

    s, _ = run(c, spec={**SPEC, "maxUnavailable": "67%"})  # floor(3*0.67)=2, minus 1 down
    assert list(states(s).values()).count("Draining") == 1


@pytest.mark.parametrize("value,total,expected", [(1, 10, 1), ("2", 10, 2), ("25%", 10, 2), ("10%", 3, 1)])
def test_max_unavailable(value, total, expected):
    assert r.max_unavailable(value, total) == expected


def test_drain_timeout_halts_and_keeps_node_cordoned():
    c = FakeCluster("a", "b")
    c.pods_left = 2
    s, _ = run(c)
    s, _ = run(c, s, now=T0 + dt.timedelta(minutes=5))
    assert states(s)["a"] == "Draining"
    s, ev = run(c, s, now=T0 + dt.timedelta(minutes=16))
    assert s["phase"] == "Halted" and states(s) == {"a": "Failed", "b": "Pending"}
    assert "drain" in s["haltReason"] and ev[0][:2] == ("Warning", "Halted")
    assert c.nodes["a"]["spec"]["unschedulable"]

    s2, _ = run(c, s, now=T0 + dt.timedelta(minutes=20))  # halted: nothing new starts
    assert states(s2) == states(s)


def test_health_timeout_and_failed_check_halt():
    c = FakeCluster("a")
    c.ds_ready = False
    s, _ = run(c)
    s, _ = run(c, s)
    c.finish("a")
    s, _ = run(c, s)
    assert states(s)["a"] == "Verifying"
    s, _ = run(c, s, now=T0 + dt.timedelta(minutes=16))
    assert s["phase"] == "Halted" and "not healthy" in s["haltReason"]

    c = FakeCluster("a")
    spec = {**SPEC, "health": {"timeout": "15m", "command": "false"}}
    s, _ = run(c, spec=spec)
    s, _ = run(c, s, spec=spec)
    c.finish("a")
    s, _ = run(c, s, spec=spec)  # update done -> health job created
    c.finish("a", ok=False, message="exit 1")
    s, _ = run(c, s, spec=spec)
    assert s["phase"] == "Halted" and "health check failed" in s["haltReason"]


def test_failed_update_job_halts():
    c = FakeCluster("a")
    s, _ = run(c)
    s, _ = run(c, s)
    c.finish("a", ok=False, message="BackoffLimitExceeded")
    s, _ = run(c, s)
    assert s["phase"] == "Halted" and "update job failed" in s["haltReason"]


def test_resume_retries_failed_node_with_new_job_names():
    c = FakeCluster("a")
    c.pods_left = 1
    s, _ = run(c)
    s, _ = run(c, s, now=T0 + dt.timedelta(minutes=16))
    assert s["phase"] == "Halted"

    s = r.resume(s)
    assert s["phase"] == "Running" and "haltReason" not in s
    assert s["nodes"]["a"]["state"] == "Pending" and s["nodes"]["a"]["attempt"] == 1
    c.pods_left = 0
    s, _ = run(c, s, now=T0 + dt.timedelta(minutes=17))
    s, _ = run(c, s, now=T0 + dt.timedelta(minutes=17))
    assert states(s)["a"] == "Updating"
    assert r.job_name("p", "a", s["slot"], 1, "update") in c.jobs


def test_window_paused_and_other_active_plan_block_start():
    c = FakeCluster("a")
    assert run(c, now=T0 + dt.timedelta(hours=5))[0] == {}
    assert run(c, spec={**SPEC, "paused": True})[0] == {}
    assert run(c, other=True)[0] == {}


def test_window_close_finishes_in_flight_then_goes_idle():
    c = FakeCluster("a", "b")
    s, _ = run(c)
    late = T0 + dt.timedelta(hours=4)
    s, _ = run(c, s, now=late)
    c.finish("a")
    s, _ = run(c, s, now=late)
    assert states(s) == {"a": "Done", "b": "Pending"}
    assert s["phase"] == "Idle" and "1 nodes not updated" in s["message"]


def test_control_plane_goes_last_and_failure_before_it_halts():
    c = FakeCluster("a-master", "b", "c")
    c.nodes["a-master"]["metadata"]["labels"] = {"node-role.kubernetes.io/control-plane": ""}
    s, _ = run(c)
    assert list(s["nodes"]) == ["b", "c", "a-master"]
    s, _ = run(c, s)
    c.finish("b")
    s, _ = run(c, s)
    assert states(s) == {"b": "Done", "c": "Draining", "a-master": "Pending"}
    s, _ = run(c, s)
    c.finish("c", ok=False, message="boom")
    s, _ = run(c, s)
    assert s["phase"] == "Halted" and states(s)["a-master"] == "Pending"
    s, _ = run(c, s)
    assert states(s)["a-master"] == "Pending"


def test_drain_disabled_never_cordons():
    c = FakeCluster("a")
    c.pods_left = 5
    spec = {**SPEC, "drain": {"enabled": False, "timeout": "15m"}}
    s, _ = run(c, spec=spec)
    s, _ = run(c, s, spec=spec)
    assert states(s)["a"] == "Updating" and not c.nodes["a"]["spec"]["unschedulable"]


def test_deleted_pending_node_is_skipped():
    c = FakeCluster("a", "b")
    s, _ = run(c)
    del c.nodes["b"]
    s, _ = run(c, s)
    assert states(s)["b"] == "Skipped"


def test_parse_duration():
    assert r.parse_duration("1h30m") == dt.timedelta(minutes=90)
    with pytest.raises(ValueError):
        r.parse_duration("15")


def test_update_scripts():
    assert scripts.update_script({"preset": "dnf", "exclude": ["kubelet"]}) == "dnf -y upgrade --refresh --exclude=kubelet"
    apt = scripts.update_script({"preset": "apt", "exclude": ["containerd*"], "commands": ["echo hi"]})
    assert "for x in 'containerd*'; do" in apt and apt.endswith("echo hi")
    assert scripts.update_script({"preset": "none", "commands": []}) == "true"
    assert "REBOOT_CHECK" in scripts.container_command("update")
    assert "up-to-date" in scripts.container_command("check")


def test_selector_string():
    sel = {"matchLabels": {"pool": "a"}, "matchExpressions": [
        {"key": "node-role.kubernetes.io/control-plane", "operator": "DoesNotExist"},
        {"key": "zone", "operator": "In", "values": ["x", "y"]}]}
    assert selector_string(sel) == "pool=a,!node-role.kubernetes.io/control-plane,zone in (x,y)"


def test_evictable_and_pod_ready_since():
    pod = lambda **meta: {"metadata": {"name": "x", **meta}, "status": {"phase": "Running"}}
    assert evictable(pod())
    assert not evictable(pod(ownerReferences=[{"kind": "DaemonSet"}]))
    assert not evictable(pod(annotations={"kubernetes.io/config.mirror": "x"}))
    assert not evictable(pod(labels={"osupdate.fnemeth.net/plan": "p"}))

    old = pod(creationTimestamp="2026-10-25T03:00:00+00:00")
    assert created_by(old, T0) and not created_by(old, T0 - dt.timedelta(minutes=5))

    ready = {"status": {"conditions": [{"type": "Ready", "status": "True", "lastTransitionTime": "2026-10-25T03:10:00+00:00"}]}}
    assert pod_ready_since(ready, None)
    assert pod_ready_since(ready, T0)
    assert not pod_ready_since(ready, T0 + dt.timedelta(hours=1))


DNF = {**SPEC, "update": {"preset": "dnf", "exclude": ["kubelet"], "commands": []}}


def test_check_up_to_date_node_is_never_cordoned():
    c = FakeCluster("a", "b")
    s, _ = run(c, spec=DNF)
    assert states(s) == {"a": "Checking", "b": "Pending"}
    assert not c.nodes["a"]["spec"]["unschedulable"]
    s, _ = run(c, s, spec=DNF)  # creates the check job
    c.finish("a", message="up-to-date")
    s, ev = run(c, s, spec=DNF)
    assert states(s) == {"a": "UpToDate", "b": "Checking"} and ("Normal", "NodeUpToDate", "a") in ev
    assert not c.nodes["a"]["spec"]["unschedulable"]


def test_check_update_needed_drains_and_check_error_halts():
    c = FakeCluster("a", "b")
    s, _ = run(c, spec=DNF)
    s, _ = run(c, s, spec=DNF)
    c.finish("a", message="update-needed")
    s, _ = run(c, s, spec=DNF)  # check passes -> drain starts the same tick -> update job
    assert states(s)["a"] == "Updating" and c.nodes["a"]["spec"]["unschedulable"]

    c = FakeCluster("a")
    s, _ = run(c, spec=DNF)
    s, _ = run(c, s, spec=DNF)
    c.finish("a", ok=False, message="check failed with exit 2")
    s, _ = run(c, s, spec=DNF)
    assert s["phase"] == "Halted" and "update check failed" in s["haltReason"]
    assert not c.nodes["a"]["spec"]["unschedulable"]


def test_check_script_composition():
    assert scripts.check_script({"preset": "none"}, "IfRequired") is None
    dnf = scripts.check_script({"preset": "dnf", "exclude": ["kubelet"]}, "Never")
    assert "check-update --refresh --exclude=kubelet" in dnf and "needs-restarting" not in dnf
    custom = scripts.check_script({"preset": "none", "check": "test -f /x"}, "IfRequired")
    assert "'test -f /x'" in custom and "reboot-required" in custom
