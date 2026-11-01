ARG FORGE_RUNTIME_IMAGE=mivern-forge-minilm-runtime:local
FROM ${FORGE_RUNTIME_IMAGE}

COPY pyproject.toml README.md LICENSE /opt/forge-source/
COPY src /opt/forge-source/src
RUN pip install --no-index --no-cache-dir --no-deps --no-build-isolation /opt/forge-source \
    && pip check \
    && rm -rf /opt/forge-source

COPY examples/execution/modal-recovery/functions.py /opt/forge-recovery/functions.py
WORKDIR /opt/forge-recovery
LABEL org.opencontainers.image.source="https://github.com/MivernLabs/mivern-embed"
