# The PRODUCTION image of the MLflow server (B32-L5H). The same server as
# Dockerfile.local, beside this one, but installed from requirements.lock, the full
# resolution (critique J3.3). Built from the context step-2/system by
# `.\fd-manager.ps1 publish`; the .dockerignore lets only the lock through.
#
# THE IMAGE HOLDS NO CODE AND NO SECRET, as the development one: the registry
# (MLFLOW_BACKEND_STORE_URI, the managed server since B32-L5F) and the artifact
# destination (MLFLOW_ARTIFACT_ROOT, s3://<bucket>/mlflow-artifacts since
# B32-L5I) come from the instance's environment.
FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PYTHONWARNINGS=ignore::DeprecationWarning,ignore::PendingDeprecationWarning

COPY mlflow/requirements.lock /tmp/requirements.lock
# --no-deps: the lock is the resolution, installed as it is (see airflow/).
RUN pip install --no-deps -r /tmp/requirements.lock \
 && useradd --create-home --uid 10001 mlflow \
 && mkdir -p /mlruns \
 && chown mlflow:mlflow /mlruns

USER mlflow
WORKDIR /home/mlflow
EXPOSE 5000

HEALTHCHECK --interval=30s --timeout=5s --start-period=30s --retries=3 \
    CMD python -c "import urllib.request; urllib.request.urlopen('http://localhost:5000/health', timeout=4)"

# Identical to Dockerfile.local: see the reasons given there for --serve-artifacts,
# --workers (MLFLOW_WORKERS, 1 in compose.prod.yml), --allowed-hosts and the
# exec form.
CMD ["sh", "-c", "exec mlflow server --backend-store-uri \"$MLFLOW_BACKEND_STORE_URI\" --serve-artifacts --artifacts-destination \"$MLFLOW_ARTIFACT_ROOT\" --default-artifact-root mlflow-artifacts:/ --host 0.0.0.0 --port 5000 --workers \"${MLFLOW_WORKERS:-4}\" --allowed-hosts \"mlflow:5000,localhost:*,127.0.0.1:*\""]
