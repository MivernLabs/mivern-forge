FROM python:3.11.15-slim-bookworm@sha256:77923445c077d8eb971b14b2b114a1d9cd4a87edb4c75654820ca4832ee8cb15
COPY --from=ghcr.io/astral-sh/uv:0.11.25 /uv /usr/local/bin/uv

ENV UV_PROJECT_ENVIRONMENT=/opt/forge-venv \
    UV_PYTHON_DOWNLOADS=never \
    UV_NO_CACHE=1
ENV PATH="/opt/forge-venv/bin:${PATH}"

WORKDIR /opt/forge-image
COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-install-project
