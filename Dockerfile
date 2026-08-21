FROM python:3.14-slim

COPY --from=ghcr.io/astral-sh/uv:latest /uv /uvx /bin/

WORKDIR /app

COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-dev

COPY minispark/ ./minispark/
COPY main.py config.toml ./

EXPOSE 5000 8000

CMD ["/app/.venv/bin/python", "main.py"]
