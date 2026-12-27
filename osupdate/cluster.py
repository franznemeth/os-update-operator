"""Kubernetes API access. Everything is returned as plain API-shaped dicts (camelCase)."""
import base64
import datetime as dt

from kubernetes import client, config
from kubernetes.client.exceptions import ApiException

from osupdate import scripts

GROUP, VERSION, PLURAL = "osupdate.fnemeth.net", "v1alpha1", "updateplans"
LABEL = f"{GROUP}/plan"


def selector_string(sel: dict) -> str:
    parts = [f"{k}={v}" for k, v in (sel.get("matchLabels") or {}).items()]
    for e in sel.get("matchExpressions") or []:
        key, values = e["key"], ",".join(e.get("values") or [])
        parts.append({"In": f"{key} in ({values})", "NotIn": f"{key} notin ({values})",
                      "Exists": key, "DoesNotExist": f"!{key}"}[e["operator"]])
    return ",".join(parts)


def evictable(pod: dict) -> bool:
    meta = pod["metadata"]
    return not (
        pod.get("status", {}).get("phase") in ("Succeeded", "Failed")
        or any(o["kind"] == "DaemonSet" for o in meta.get("ownerReferences") or [])
        or "kubernetes.io/config.mirror" in (meta.get("annotations") or {})
        or LABEL in (meta.get("labels") or {})
    )


def created_by(pod: dict, t: dt.datetime) -> bool:
    return dt.datetime.fromisoformat(pod["metadata"]["creationTimestamp"]) <= t


def pod_ready_since(pod: dict, since) -> bool:
    for c in pod.get("status", {}).get("conditions") or []:
        if c["type"] == "Ready":
            return c["status"] == "True" and (since is None or dt.datetime.fromisoformat(c["lastTransitionTime"]) >= since)
    return False


def _ignore(status, fn, *args, **kwargs):
    try:
        return fn(*args, **kwargs)
    except ApiException as e:
        if e.status != status:
            raise


class Cluster:
    def __init__(self, namespace: str, image: str):
        try:
            config.load_incluster_config()
        except config.ConfigException:
            config.load_kube_config()
        self.namespace, self.image = namespace, image
        self.core, self.batch, self.custom = client.CoreV1Api(), client.BatchV1Api(), client.CustomObjectsApi()
        self.dict = client.ApiClient().sanitize_for_serialization

    # nodes and pods
    def list_nodes(self, sel: dict) -> list:
        return [self.dict(n) for n in self.core.list_node(label_selector=selector_string(sel)).items]

    def get_node(self, name: str):
        node = _ignore(404, self.core.read_node, name)
        return node and self.dict(node)

    def cordon(self, name: str, on: bool):
        self.core.patch_node(name, {"spec": {"unschedulable": on}})

    def _pods(self, node: str) -> list:
        return [self.dict(p) for p in self.core.list_pod_for_all_namespaces(field_selector=f"spec.nodeName={node}").items]

    def drain(self, node: str, cordoned: dt.datetime) -> int:
        """Request eviction of all evictable pods from before the cordon; returns how many are still there."""
        pods = [p for p in self._pods(node) if evictable(p) and created_by(p, cordoned)]
        for p in pods:
            meta = p["metadata"]
            body = client.V1Eviction(metadata=client.V1ObjectMeta(name=meta["name"], namespace=meta["namespace"]))
            try:
                self.core.create_namespaced_pod_eviction(meta["name"], meta["namespace"], body)
            except ApiException as e:
                if e.status not in (404, 429):  # 429 = blocked by a PodDisruptionBudget, retry next tick
                    raise
        return len(pods)

    def daemonset_pods_ready(self, node: str, since) -> bool:
        return all(pod_ready_since(p, since) for p in self._pods(node)
                   if any(o["kind"] == "DaemonSet" for o in p["metadata"].get("ownerReferences") or []))

    # jobs
    def create_job(self, name: str, node: str, plan: str, host_script: str, mode: str = "run"):
        labels = {LABEL: plan, f"{GROUP}/node": node}
        env = [{"name": "HOST_SCRIPT", "value": host_script}, {"name": "REBOOT_CHECK", "value": scripts.REBOOT_CHECK}]
        body = {
            "metadata": {"name": name, "labels": labels},
            "spec": {
                "backoffLimit": 0,
                "activeDeadlineSeconds": 3600,
                "ttlSecondsAfterFinished": 86400,
                "template": {
                    "metadata": {"labels": labels},
                    "spec": {
                        "nodeName": node,
                        "hostPID": True,
                        "restartPolicy": "Never",
                        "tolerations": [{"operator": "Exists"}],
                        "containers": [{
                            "name": "run",
                            "image": self.image,
                            "imagePullPolicy": "IfNotPresent",
                            "command": ["sh", "-c", scripts.container_command(mode)],
                            "env": env,
                            "securityContext": {"privileged": True, "runAsUser": 0},
                        }],
                    },
                },
            },
        }
        _ignore(409, self.batch.create_namespaced_job, self.namespace, body)

    def job_result(self, name: str):
        """None while running (or missing), else (succeeded, message)."""
        job = _ignore(404, self.batch.read_namespaced_job, name, self.namespace)
        conditions = {c.type: c for c in (job and job.status.conditions) or [] if c.status == "True"}
        if "Failed" not in conditions and "Complete" not in conditions:
            return None
        message = ""
        for pod in self.core.list_namespaced_pod(self.namespace, label_selector=f"job-name={name}").items:
            for cs in pod.status.container_statuses or []:
                if cs.state.terminated and cs.state.terminated.message:
                    message = cs.state.terminated.message.strip()
        if "Failed" in conditions:
            failed = conditions["Failed"]
            return False, message or failed.message or failed.reason
        return True, message

    # plans
    def list_plans(self) -> list:
        return self.custom.list_cluster_custom_object(GROUP, VERSION, PLURAL)["items"]

    def get_plan(self, name: str) -> dict:
        return self.custom.get_cluster_custom_object(GROUP, VERSION, PLURAL, name)

    def set_plan_status(self, name: str, status: dict):
        # JSON patch replaces status wholesale (a merge patch would keep stale per-node keys).
        self.custom.patch_cluster_custom_object_status(GROUP, VERSION, PLURAL, name, [{"op": "add", "path": "/status", "value": status}],
                                                       _content_type="application/json-patch+json")

    def remove_annotation(self, name: str, key: str):
        self.custom.patch_cluster_custom_object(GROUP, VERSION, PLURAL, name, {"metadata": {"annotations": {key: None}}})

    def read_secret(self, name: str, key: str) -> str:
        return base64.b64decode(self.core.read_namespaced_secret(name, self.namespace).data[key]).decode()
