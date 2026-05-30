# Re-export so uvicorn can import `ccproxy_server:app`.
from server import *  # noqa: F401,F403
from server import app as app  # noqa: F401,PLC0414
