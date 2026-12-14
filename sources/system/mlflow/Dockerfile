# MLflow tracking server and model registry (B3-S2, B32-L2).
#
# THE IMAGE HOLDS NO CODE AND NO SECRET. The server needs nothing from this
# directory, so nothing is copied but requirements.txt: a `COPY . .` would one
# day carry a .env into the image, then into the registry. The backend store
# and the artifact destination come from the runtime environment
# (docker-compose.yml, cloud-init), never from build arguments.
FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PYTHONWARNINGS=ignore::DeprecationWarning,ignore::PendingDeprecationWarning

COPY requirements.txt /tmp/requirements.txt
RUN pip install -r /tmp/requirements.txt \
 && useradd --create-home --uid 10001 mlflow \
 && mkdir -p /mlruns \
 && chown mlflow:mlflow /mlruns

# NOT ROOT, as the dashboard and the producer. /mlruns is created here owned by
# mlflow so that a NEW volume inherits it. A volume created by an earlier root
# image keeps root as owner: give it once with
#     docker compose exec -u root mlflow chown -R 10001:10001 /mlruns
USER mlflow
WORKDIR /home/mlflow
EXPOSE 5000

HEALTHCHECK --interval=30s --timeout=5s --start-period=30s --retries=3 \
    CMD python -c "import urllib.request; urllib.request.urlopen('http://localhost:5000/health', timeout=4)"

# --serve-artifacts : the SERVER writes the artifacts, the client POSTs them
# over HTTP. Without it an MLflow client writes to --default-artifact-root with
# its OWN filesystem, and the Airflow container (uid 50000) cannot create a
# directory in a volume the mlflow container made:
#     PermissionError: [Errno 13] Permission denied: '/mlruns/artifacts'
#
# Mounting the volume into Airflow would NOT have been enough -- that was the
# first attempt -- because the uids differ. Proxying removes the shared
# filesystem from the problem rather than patching its permissions, and it is
# also the form this would take on more than one machine.
#
# --allowed-hosts : the Host headers the server accepts (protection against DNS
# rebinding, MLflow 3). mlflow:5000 is the address Airflow uses
# (MLFLOW_TRACKING_URI); localhost:* and 127.0.0.1:* are the interface through
# the published port or an SSH tunnel. "*" would accept any host.
#
# EXEC FORM, through `sh -c "exec ..."`: the variables are expanded by the
# shell, then mlflow replaces it as PID 1 and receives docker stop's SIGTERM.
CMD ["sh", "-c", "exec mlflow server --backend-store-uri \"$MLFLOW_BACKEND_STORE_URI\" --serve-artifacts --artifacts-destination \"$MLFLOW_ARTIFACT_ROOT\" --default-artifact-root mlflow-artifacts:/ --host 0.0.0.0 --port 5000 --allowed-hosts \"mlflow:5000,localhost:*,127.0.0.1:*\""]
