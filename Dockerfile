FROM python:3.13-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

# Install dependencies from metadata before copying frequently changed code.
# README.md is required by the metadata; no app package is installed twice.
COPY pyproject.toml README.md ./
RUN python -m pip install . \
    && groupadd --gid 10001 navidrome-proxy \
    && useradd --uid 10001 --gid navidrome-proxy --no-create-home \
        --shell /usr/sbin/nologin navidrome-proxy \
    && install -d -o 10001 -g 10001 -m 0750 /data
COPY app ./app

USER navidrome-proxy
EXPOSE 4534

HEALTHCHECK --interval=30s --timeout=3s --start-period=5s --retries=3 \
    CMD ["python", "-c", "import urllib.request; urllib.request.build_opener(urllib.request.ProxyHandler({})).open('http://127.0.0.1:4534/healthz', timeout=2).close()"]

CMD ["uvicorn", "app.subsonic_runtime:create_app", "--factory", "--host", "0.0.0.0", "--port", "4534", "--timeout-graceful-shutdown", "10"]
