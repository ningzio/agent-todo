FROM python:3.12-slim

COPY --from=ghcr.io/astral-sh/uv:latest /uv /usr/local/bin/uv

WORKDIR /app
ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    PYTHONUNBUFFERED=1

COPY pyproject.toml uv.lock .python-version ./
COPY shared/ shared/
COPY server/ server/
COPY worker/ worker/

ARG VCS_REF=unknown
RUN printf '%s\n' "$VCS_REF" > /app/VERSION \
    && uv sync --frozen --no-dev --no-editable && mkdir -p /app/data

EXPOSE 8080

HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
  CMD ["python", "-c", "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8080/health')"]

CMD [".venv/bin/uvicorn", "server.main:app", "--host", "0.0.0.0", "--port", "8080"]
