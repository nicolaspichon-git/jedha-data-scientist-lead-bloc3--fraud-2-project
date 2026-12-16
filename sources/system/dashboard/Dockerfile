# The PRODUCTION image of the dashboard (B32-L5H): the code inside, the
# versions of the lock. Built from the context step-2/system by
# `.\fd-manager.ps1 publish` (see .dockerignore, an allow-list).
#
# The development image (Dockerfile.local, beside this one) mounts dashboard/,
# fraud/, sql/ and governance.yml read-only; this one carries them, and only
# them: no MLflow, no scikit-learn, no Airflow, as in development.
FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PYTHONPATH=/opt/project:/opt/project/dashboard

COPY dashboard/requirements.lock /tmp/requirements.lock
# --no-deps: the lock is the resolution, installed as it is (see airflow/).
RUN pip install --no-deps -r /tmp/requirements.lock \
 && useradd --create-home --uid 10001 dashboard

# Owned by root and read-only to the process: the code is not the dashboard's
# to change. The reports are read on the instance's volume, mounted read-only
# by compose.prod.yml where Airflow writes them: no cloud key in this image's
# container, and no pyarrow (decision of 16 December, B32-L5D).
COPY dashboard /opt/project/dashboard
COPY fraud /opt/project/fraud
COPY sql /opt/project/sql
COPY governance.yml /opt/project/governance.yml

# NOT ROOT: the one container a browser talks to.
USER dashboard
WORKDIR /opt/project/dashboard
EXPOSE 8501

HEALTHCHECK --interval=30s --timeout=5s --start-period=20s --retries=3 \
    CMD python -c "import urllib.request; urllib.request.urlopen('http://localhost:8501/_stcore/health', timeout=4)"

CMD ["streamlit", "run", "app.py"]
