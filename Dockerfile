FROM python:3.12-slim

# Non-editable install: the package lives in .venv/site-packages, so the lakehouse
# location must be explicit (LAKEHOUSE_DIR) instead of derived from __file__.
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    UV_LINK_MODE=copy \
    UV_COMPILE_BYTECODE=1 \
    LAKEHOUSE_DIR=/app/data/lakehouse \
    PATH="/app/.venv/bin:$PATH"

WORKDIR /app

COPY --from=ghcr.io/astral-sh/uv:0.11 /uv /usr/local/bin/uv

COPY pyproject.toml uv.lock .python-version README.md ./
COPY src ./src

RUN uv sync --locked --no-dev --no-editable \
    && useradd --create-home --shell /bin/bash appuser \
    && mkdir -p /app/data/lakehouse \
    && chown -R appuser:appuser /app

USER appuser

RUN lakehouse-run --days 7

EXPOSE 8000

# Set LAKEHOUSE_API_TOKEN at runtime to require a token on POST /run-backfill.
HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
    CMD python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8000/health')"

CMD ["uvicorn", "medallion_lakehouse_etl.api:app", "--host", "0.0.0.0", "--port", "8000"]
