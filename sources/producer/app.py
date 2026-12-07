"""The entry point of the producer: what uvicorn and gunicorn start (app:app).

Block: B32.
Lot: B32-L1.
Competency: B32-C2, B32-C4.
Covers: B32-EC4-08A, B32-EI2-06.

THREE STEPS, AND ONLY THESE: load producer/.env in development, read the
settings from the environment, build the service. The service itself -- its
corpus, its window, its routes -- is src/service.py.
"""
import logging

import uvicorn

from src import paths, service, settings

# The public interface of this module: what app.py and the tests use.
__all__ = []

# .ENV IN DEVELOPMENT ONLY. A developer keeps the settings in producer/.env;
# the image has none (.dockerignore keeps it out of the build context) and
# receives its settings from the environment. python-dotenv is therefore a
# development dependency (requirements-dev.txt), imported only when the file
# exists. load_dotenv does not override a variable already set.
DOTENV = paths.PRODUCER_ROOT_PATH / ".env"
if DOTENV.is_file():
    from dotenv import load_dotenv
    load_dotenv(DOTENV)

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)-7s %(message)s")

SETTINGS = settings.settings_from_env()
app = service.create_app(SETTINGS)


if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=SETTINGS.port)
