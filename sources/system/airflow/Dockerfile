# The PRODUCTION image of Airflow (B32-L5H): the code inside, the versions of
# the lock. Built by `.\fd-manager.ps1 publish` from the context step-2/system
# (see .dockerignore, an allow-list), tagged by commit, pushed to the registry.
#
# The development image (Dockerfile.local, beside this one) mounts the code and
# installs requirements.txt; this one carries the code it was tested with and
# installs requirements.lock, the full resolution: two builds of one commit
# give the same image (critique J3.3).
#
# NO SECRET: .env, secrets/ and runtime/ never reach the context. The
# connection, the keys and the webhooks come from the instance's environment.
# The slim variant, as the development image: see the reason in Dockerfile.local.
FROM apache/airflow:slim-2.10.4-python3.11

COPY airflow/requirements.lock /tmp/requirements.lock
# --no-deps: THE LOCK IS THE RESOLUTION, installed as it is and not solved
# again: the lock reproduces exactly the image the tests passed against. It was
# first needed because the regular base image carried a provider declaring
# pandas<2.2 against our 2.3.3; the slim base removed that conflict at the
# root, and pip check is clean -- --no-deps stays, for the reason above.
RUN pip install --no-cache-dir --no-deps -r /tmp/requirements.lock

# Where the development stack mounts them, so the code finds what it looks
# for at the same paths (PYTHONPATH, governance.yml, sql/).
COPY --chown=airflow:root airflow/dags /opt/airflow/dags
COPY --chown=airflow:root fraud /opt/project/fraud
COPY --chown=airflow:root sql /opt/project/sql
COPY --chown=airflow:root tools /opt/project/tools
COPY --chown=airflow:root governance.yml /opt/project/governance.yml

ENV PYTHONPATH=/opt/project \
    AIRFLOW__CORE__DAGS_FOLDER=/opt/airflow/dags
