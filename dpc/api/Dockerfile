# One image for api, ray-head and ray-worker: a Ray client must have the same Python and Ray
# versions as the cluster, and the workers must import the task code (app.ray_tasks). Built from
# the project root (context ..) because the models generated from the contracts are in shared/.
FROM ghcr.io/astral-sh/uv:0.13.1-python3.14-trixie-slim

ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=never \
    PYTHONUNBUFFERED=1 \
    PATH="/srv/.venv/bin:$PATH" \
    PYTHONPATH=/srv/shared:/srv
WORKDIR /srv

COPY dpc/api/pyproject.toml dpc/api/uv.lock ./
RUN --mount=type=cache,target=/root/.cache/uv uv sync --frozen --no-dev

COPY shared ./shared
COPY dpc/api/app ./app
RUN mkdir -p /data /faults

EXPOSE 8000
CMD ["python", "-m", "app.serve"]
