# syntax=docker/dockerfile:1
# Two stages: build wheels with the full toolchain, run on a slim image as a non-root user.
FROM python:3.12-slim AS build
WORKDIR /src
COPY requirements.txt .
RUN pip wheel --no-cache-dir --wheel-dir /wheels -r requirements.txt

FROM python:3.12-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 \
    DATABASE_PATH=/data/broker.db PROVIDER_DATABASE_PATH=/data/provider.db
RUN useradd --system --uid 10001 --home /app broker && mkdir -p /data && chown broker /data
WORKDIR /app
COPY --from=build /wheels /wheels
RUN pip install --no-cache-dir /wheels/* && rm -rf /wheels
COPY broker ./broker
USER broker
VOLUME ["/data"]
EXPOSE 8000
HEALTHCHECK --interval=15s --timeout=3s --start-period=10s --retries=3 \
  CMD python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8000/readyz', timeout=2)"
# One process on purpose: the broker keeps state in memory and is the only SQLite writer.
CMD ["uvicorn", "broker.api:app", "--host", "0.0.0.0", "--port", "8000", "--workers", "1"]
