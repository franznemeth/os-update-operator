FROM python:3.12-slim
# nsenter (util-linux) is how update jobs reach the host; fail the build if it's missing.
RUN command -v nsenter
WORKDIR /app
COPY pyproject.toml ./
COPY osupdate ./osupdate
RUN pip install --no-cache-dir .
# The operator runs unprivileged; update jobs override this with runAsUser 0 + privileged.
USER 65534
CMD ["kopf", "run", "--standalone", "--all-namespaces", "--liveness=http://0.0.0.0:8081/healthz", "-m", "osupdate.main"]
