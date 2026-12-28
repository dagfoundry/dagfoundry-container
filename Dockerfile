FROM python:3.13-slim AS build
ARG EXTRAS=""
COPY --from=ghcr.io/astral-sh/uv:0.13.12 /uv /bin/uv
WORKDIR /app
ENV UV_PYTHON_DOWNLOADS=never UV_LINK_MODE=copy
COPY pyproject.toml uv.lock ./
RUN uv sync --locked --no-dev --no-install-project ${EXTRAS}
COPY LICENSE ./
COPY src/ src/
RUN uv sync --locked --no-dev --no-editable ${EXTRAS}

FROM python:3.13-slim
ARG EXTRAS=""
# WeasyPrint loads Pango at run time and needs a font. The slim image has neither.
RUN case " ${EXTRAS} " in \
      *" pdf "*|*" reporting "*|*"=pdf "*|*"=reporting "*|*" --all-extras "*) \
        apt-get update \
        && apt-get install -y --no-install-recommends \
             fonts-dejavu-core libharfbuzz-subset0 libpango-1.0-0 libpangoft2-1.0-0 \
        && rm -rf /var/lib/apt/lists/* ;; \
    esac
WORKDIR /app
ENV PATH="/app/.venv/bin:$PATH" PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 DAGFOUNDRY_DATA_DIR=/data
COPY --from=build /app/.venv /app/.venv
RUN mkdir /data && chown 10001:10001 /data
# The user has no home folder, so give the font cache a writable place.
ENV XDG_CACHE_HOME=/tmp/.cache
USER 10001:10001
ENTRYPOINT ["dagfoundry-container"]
CMD ["run"]
