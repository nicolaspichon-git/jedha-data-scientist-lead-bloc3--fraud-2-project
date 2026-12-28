# A slim base. Python 3.11, as in the Airflow image; the packages are the producer's
# own (its pandas is not the pipeline's): the two only meet through the HTTP contract.
FROM python:3.11-slim

WORKDIR /home/app

# THE LOCK, NOT THE DECLARATION (critique J3.3, B32-L5O): requirements.lock is the
# full resolution of requirements.txt, transitive packages included, written by
# .\fd-producer.ps1 lock. Two builds of the same commit give the same image.
COPY requirements.lock .
RUN pip install --no-cache-dir -r requirements.lock && useradd --create-home --uid 10001 producer

COPY app.py .
COPY src ./src
COPY static ./static
COPY template ./template

# THE CORPUS IS IN THE IMAGE (B32-L5B, decided 2026-12-09). Read from the cache
# with PRODUCER_CORPUS_BUCKET left unset: no AWS key in the cloud, no download at
# each start, and the SHA-256 recorded beside it is still checked (src/fetch.py).
# The build needs data/cache/fraudTest.csv: fd-producer.ps1 build checks it.
COPY --chown=producer:producer data/cache/fraudTest.csv data/cache/fraudTest.csv.sha256 ./data/cache/
USER producer

# PORT: read by the command below, so a deployment changes the port without rewriting it.
ENV PORT=4000

CMD ["sh", "-c", "exec gunicorn app:app --bind 0.0.0.0:$PORT --worker-class uvicorn.workers.UvicornWorker --workers 1"]
