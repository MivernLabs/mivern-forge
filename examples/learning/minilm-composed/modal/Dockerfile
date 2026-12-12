ARG FORGE_RUNTIME_IMAGE=mivern-forge-minilm-runtime:local
FROM ${FORGE_RUNTIME_IMAGE}

ENV PYTHONDONTWRITEBYTECODE=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    HF_HUB_OFFLINE=1 \
    HF_DATASETS_OFFLINE=1 \
    TRANSFORMERS_OFFLINE=1 \
    TOKENIZERS_PARALLELISM=false \
    OMP_NUM_THREADS=1 \
    MKL_NUM_THREADS=1

COPY examples/learning/minilm-smoke/modal/requirements.lock /opt/forge-composed/requirements.lock
RUN cmp /opt/forge-smoke/requirements.lock /opt/forge-composed/requirements.lock

COPY pyproject.toml README.md LICENSE /opt/forge-source/
COPY src /opt/forge-source/src
RUN pip install --no-index --no-cache-dir --no-deps --no-build-isolation /opt/forge-source \
    && pip check \
    && rm -rf /opt/forge-source

COPY examples/learning/minilm-composed/evaluate.py /opt/forge-composed/evaluate.py
WORKDIR /opt/forge-composed
ENV HF_HOME=/tmp/huggingface
LABEL org.opencontainers.image.source="https://github.com/MivernLabs/mivern-forge"
