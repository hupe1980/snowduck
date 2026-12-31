FROM python:3.11-slim AS builder

WORKDIR /app

RUN pip install --no-cache-dir uv

COPY pyproject.toml README.md LICENSE ./
COPY snowduck/ ./snowduck/

RUN uv build --wheel

FROM python:3.11-slim

WORKDIR /app

COPY --from=builder /app/dist/ /tmp/dist/
RUN pip install --no-cache-dir "$(ls /tmp/dist/*.whl)[server]" && rm -rf /tmp/dist

RUN useradd --create-home --shell /bin/bash snowduck
USER snowduck

EXPOSE 8000

HEALTHCHECK --interval=30s --timeout=10s --start-period=5s --retries=3 \
    CMD python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8000/v2/streaming/hostname')" || exit 1

ENTRYPOINT ["snowduck"]
CMD ["--host", "0.0.0.0", "--port", "8000"]
