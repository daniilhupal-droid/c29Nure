# One image for app-a, app-b, gateway-a, gateway-b, publisher and worker: the command in
# web/compose.yaml selects the process. Built from the project root (context ..) because the
# models generated from the contracts are in shared/. Python 3.14, dependencies from uv.lock.
FROM ghcr.io/astral-sh/uv:0.13.1-python3.14-trixie-slim

ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=never \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/srv/shared:/srv \
    PATH="/srv/.venv/bin:$PATH"
WORKDIR /srv

COPY web/server/pyproject.toml web/server/uv.lock ./
RUN --mount=type=cache,target=/root/.cache/uv uv sync --frozen --no-dev

COPY shared ./shared
COPY web/server/app ./app
RUN mkdir -p /faults

EXPOSE 8000
CMD ["python", "-m", "app.serve", "app.main:app"]
