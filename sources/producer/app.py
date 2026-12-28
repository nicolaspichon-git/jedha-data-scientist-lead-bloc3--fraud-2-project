"""The entry point of the producer: what uvicorn and gunicorn start (app:app).

Block: B32.
Lot: B32-L1.
Competency: B32-C2, B32-C4.

THREE STEPS, AND ONLY THESE: load producer/.env in development, read the
settings from the environment, build the service. The service itself -- its
corpus, its window, its routes -- is src/service.py.
"""
import logging
import uvicorn
from src import paths, service, settings

# The public python interface of this module: nothing (this is a terminal application).
__all__ = ["app"]  # The object uvicorn and gunicorn start, built from the environment.

# .ENV IN DEVELOPMENT ONLY. A developer keeps the settings in producer/.env;
# the image has none (.dockerignore keeps it out of the build context) and
# receives its settings from the environment. python-dotenv is therefore a
# development dependency (requirements-dev.txt), imported only when the file
# exists. load_dotenv does not override a variable already set.
_DOTENV = paths.PRODUCER_ROOT_PATH / ".env"
if _DOTENV.is_file():
    from dotenv import load_dotenv
    load_dotenv(_DOTENV)

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)-7s %(message)s")

_SETTINGS = settings.settings_from_env()
app = service.create_app(_SETTINGS)  # do not rename this object: the Dockerfile uses the name "app".

if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=_SETTINGS.port)
