FROM python:3.13-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

# README.md is required by the project's package metadata.
COPY pyproject.toml README.md ./
COPY app ./app
RUN python -m pip install . \
    && groupadd --gid 10001 navidrome-proxy \
    && useradd --uid 10001 --gid navidrome-proxy --no-create-home \
        --shell /usr/sbin/nologin navidrome-proxy

USER navidrome-proxy
EXPOSE 4534

CMD ["uvicorn", "app.proxy:app", "--host", "0.0.0.0", "--port", "4534"]
