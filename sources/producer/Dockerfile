# A slim base with a declared requirements.txt so that a build is reproducible. 
# Python 3.11 to match the Airflow image, so a pandas that reads the corpus one way there reads it the same way here.
FROM python:3.11-slim

WORKDIR /home/app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app.py .
COPY src ./src
COPY static ./static
COPY template ./template

# THE CORPUS IS IN THE IMAGE (B32-L5.2, decided 2026-12-09). Read from the cache
# with PRODUCER_CORPUS_BUCKET left unset: no AWS key in the cloud, no download at
# each start, and the SHA-256 recorded beside it is still checked (src/fetch.py).
# The build needs data/cache/fraudTest.csv: fd-producer.ps1 build checks it.
COPY data/cache/fraudTest.csv data/cache/fraudTest.csv.sha256 ./data/cache/

# A NON-ROOT USER: this service is reachable over HTTP and reads a corpus of
# personal data. It needs no privilege at all.
RUN useradd --create-home --uid 10001 producer && chown -R producer /home/app
USER producer

# PORT, so compose decides and the command does not have to be rewritten.
ENV PORT=4000

CMD ["sh", "-c", "exec gunicorn app:app --bind 0.0.0.0:$PORT --worker-class uvicorn.workers.UvicornWorker --workers 1"]
