import os

import uvicorn

from minispark.config import load_config

config = load_config()
role = os.environ.get("ROLE", "coordinator")

match role:
    case "coordinator":
        from minispark.coordinator import app

        port = int(os.environ.get("PORT", config.coordinator.port))
        uvicorn.run(app, host=config.coordinator.host, port=port)
    case "worker":
        from minispark.worker import app

        port = int(os.environ.get("PORT", config.worker.port))
        uvicorn.run(app, host=config.worker.host, port=port)
    case _:
        raise ValueError(f"unknown ROLE: {role}")
