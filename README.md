# os-update-operator

A Kubernetes operator that keeps node operating systems up to date. You describe *what* and *when* in an
`UpdatePlan` custom resource; the operator updates nodes a few at a time and **halts the moment a node
doesn't come back healthy**.

Per node: check for updates → cordon → drain (PDBs respected) → run update on the host → reboot if needed → verify → uncordon.
Nodes with nothing to update are never cordoned.

## Install

The update jobs run privileged in the release namespace, so it must allow privileged pods:

```sh
kubectl create namespace osupdate
kubectl label namespace osupdate pod-security.kubernetes.io/enforce=privileged
helm install osupdate oci://ghcr.io/franznemeth/charts/os-update-operator -n osupdate
```

With ArgoCD, use `CreateNamespace=true` plus `managedNamespaceMetadata.labels` for the PSA label.
The CRD ships in the chart's `crds/` directory.

## UpdatePlan

```yaml
apiVersion: osupdate.fnemeth.net/v1alpha1
kind: UpdatePlan
metadata:
  name: workers
spec:
  nodeSelector:
    matchExpressions:
      - {key: node-role.kubernetes.io/control-plane, operator: DoesNotExist}
  maxUnavailable: 1          # or "25%"; nodes already NotReady/cordoned count against it
  schedule: "0 3 * * SUN"    # cron, UTC
  window: 4h                 # no new node starts after the window closes
  paused: false              # finish in-flight nodes, start no new ones
  update:
    preset: dnf              # dnf | apt | none
    # exclude defaults to kubelet, kubeadm, kubectl, kubernetes-cni, cri-tools, cri-o, containerd*
    commands: []             # extra host commands after the preset, or alone with preset: none
    check: ""                # extra host check before draining: exit 0 = needed, 1 = up to date, else error
  reboot: IfRequired         # IfRequired | Always | Never
  drain:
    enabled: true            # false on single-node clusters: neither cordon nor drain
    timeout: 15m
  health:
    timeout: 15m             # Ready + DaemonSet pods Ready + command, measured from end of update
    command: ""              # optional host command, non-zero exit halts
  notify:
    webhookSecretRef: {name: osupdate-webhook, key: url}   # POST on Halted / Completed
```

Nodes run in name order, control-plane nodes last. Only one plan is active at a time; a halted plan
also blocks the others.

**Update check**: before touching a node, the preset checks for updates (`dnf check-update`, or
`apt-get -s upgrade` minus excluded packages), plus your `check` command if set, plus a pending reboot
unless `reboot: Never`. Any of them saying "needed" updates the node; otherwise it is marked `UpToDate`
and skipped. A check error halts the plan. With `preset: none` and no `check`, every node is updated.

**Reboot detection**: `/var/run/reboot-required` (apt) or `dnf needs-restarting -r` (needs
`dnf-plugins-core`; on dnf5 the `dnf5-plugins` package).

**Webhook payload**: `{"text": ..., "content": ..., "plan", "reason", "message"}`, so Slack, Mattermost
and Discord webhooks work as-is.

## When a plan halts

```sh
kubectl get updateplans                       # REASON column shows what failed
kubectl describe updateplan workers           # events + per-node status
```

The failed node stays cordoned. Fix it, then resume. The failed node is retried first:

```sh
kubectl annotate updateplan workers osupdate.fnemeth.net/resume=now
```

Resume is an annotation rather than a spec field, so ArgoCD self-heal can't fight the operator over it.

## Metrics

Port 8080 (`metrics.serviceMonitor.enabled=true` for Prometheus Operator):

- `osupdate_plan_phase{plan,phase}`: 1 for the current phase
- `osupdate_node_results_total{plan,result}`: `updated` / `uptodate` / `failed`

Suggested alert: `osupdate_plan_phase{phase="Halted"} == 1`.

## Development

```sh
python -m venv .venv && .venv/bin/pip install -e '.[test]'
.venv/bin/pytest            # state machine tests against a fake cluster
tests/e2e/run.sh            # kind + docker: real install, one passing and one halting plan
```

Release: push a `vX.Y.Z` tag. CI publishes `ghcr.io/<owner>/os-update-operator:X.Y.Z` and the chart
at `oci://ghcr.io/<owner>/charts/os-update-operator`.
