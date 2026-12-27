FROM python:3.13-slim AS build
ARG EXTRAS=""
COPY --from=ghcr.io/astral-sh/uv:0.13.12 /uv /bin/uv
WORKDIR /app
ENV UV_PYTHON_DOWNLOADS=never UV_LINK_MODE=copy
COPY pyproject.toml uv.lock ./
RUN uv sync --locked --no-dev --no-install-project ${EXTRAS}
COPY src/ src/
RUN uv sync --locked --no-dev --no-editable ${EXTRAS}

FROM python:3.13-slim
WORKDIR /app
ENV PATH="/app/.venv/bin:$PATH" PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 DAGFOUNDRY_DATA_DIR=/data
COPY --from=build /app/.venv /app/.venv
RUN mkdir /data && chown 10001:10001 /data
USER 10001:10001
ENTRYPOINT ["dagfoundry-container"]
CMD ["run"]
