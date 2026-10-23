"""Shell scripts that run on the host (via nsenter into PID 1's namespaces)."""
import shlex

NSENTER = "nsenter -t 1 -m -u -i -n -p --"

# Exit 0 when the host wants a reboot (apt flag file, or dnf needs-restarting -r exiting 1).
REBOOT_CHECK = """\
[ -f /var/run/reboot-required ] && exit 0
if command -v dnf >/dev/null 2>&1 && dnf needs-restarting --help >/dev/null 2>&1; then
  dnf needs-restarting -r >/dev/null 2>&1 || exit 0
fi
exit 1
"""

REBOOT = "systemctl reboot"

# Temporarily hold matching packages, unholding only the ones we held ourselves.
APT = """\
export DEBIAN_FRONTEND=noninteractive
apt-get update
held=""
trap 'if [ -n "$held" ]; then apt-mark unhold $held; fi' EXIT
for p in $(dpkg-query -W -f='${Package}\\n'); do
  for x in %s; do
    case "$p" in $x) apt-mark showhold | grep -qx "$p" || { apt-mark hold "$p"; held="$held $p"; };; esac
  done
done
apt-get -y -o Dpkg::Options::=--force-confdef -o Dpkg::Options::=--force-confold upgrade --with-new-pkgs
"""

# Check scripts follow one contract: exit 0 = update needed, 1 = up to date, anything else = error.
# dnf check-update exits 100 when updates are available, 0 when none.
DNF_CHECK = """\
rc=0; dnf -q check-update --refresh %s >/dev/null || rc=$?
[ $rc = 100 ] && exit 0
[ $rc = 0 ] && exit 1
exit 2
"""

APT_CHECK = """\
apt-get update -qq >/dev/null || exit 2
for p in $(apt-get -s upgrade --with-new-pkgs | awk '/^Inst /{print $2}'); do
  skip=""
  for x in %s; do case "$p" in $x) skip=1;; esac; done
  [ -z "$skip" ] && exit 0
done
exit 1
"""


def _globs(exclude: list) -> str:
    return " ".join(shlex.quote(x) for x in exclude) or "''"


def update_script(update: dict) -> str:
    exclude = update.get("exclude") or []
    lines = []
    if update.get("preset") == "dnf":
        lines.append("dnf -y upgrade --refresh" + (f" --exclude={shlex.quote(','.join(exclude))}" if exclude else ""))
    elif update.get("preset") == "apt":
        lines.append(APT % _globs(exclude))
    lines += update.get("commands") or []
    return "\n".join(lines) or "true"


def check_script(update: dict, reboot: str):
    """Script deciding whether a node needs updating, or None when there is nothing to check
    (preset none without a custom check: always update)."""
    exclude = update.get("exclude") or []
    checks = []
    if update.get("preset") == "dnf":
        checks.append(DNF_CHECK % (f"--exclude={shlex.quote(','.join(exclude))}" if exclude else ""))
    elif update.get("preset") == "apt":
        checks.append(APT_CHECK % _globs(exclude))
    if update.get("check"):
        checks.append(update["check"])
    if not checks:
        return None
    if reboot != "Never":
        checks.append(REBOOT_CHECK)  # a pending reboot counts as an update to apply
    # Any check saying "needed" wins; any error aborts; otherwise up to date.
    parts = [f"rc=0; sh -c {shlex.quote(c)} || rc=$?\n[ $rc = 0 ] && exit 0\n[ $rc = 1 ] || exit 2" for c in checks]
    return "\n".join(parts) + "\nexit 1"


def container_command(mode: str = "run") -> str:
    """Command for the job container. The host script comes in via $HOST_SCRIPT to avoid quoting.

    run: plain; update: also report a pending reboot; check: report update-needed / up-to-date.
    Results go to the termination message, which the operator reads from the finished pod.
    """
    if mode == "check":
        return (f'rc=0; {NSENTER} sh -c "$HOST_SCRIPT" || rc=$?; case $rc in '
                '0) echo update-needed > /dev/termination-log;; '
                '1) echo up-to-date > /dev/termination-log;; '
                '*) echo "check failed with exit $rc" > /dev/termination-log; exit $rc;; esac')
    cmd = f'{NSENTER} sh -ec "$HOST_SCRIPT"'
    if mode == "update":
        cmd += f' && if {NSENTER} sh -c "$REBOOT_CHECK"; then echo reboot-required > /dev/termination-log; fi'
    return cmd
