FROM python:3.12-slim-bookworm@sha256:623674a14ef93d052bb9b0de4dbf5f28eb578a35263838941cc8aa43213c1487

ENV PYTHONDONTWRITEBYTECODE=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    HF_HUB_OFFLINE=1 \
    HF_DATASETS_OFFLINE=1 \
    TRANSFORMERS_OFFLINE=1 \
    TOKENIZERS_PARALLELISM=false \
    OMP_NUM_THREADS=1 \
    MKL_NUM_THREADS=1

COPY examples/learning/minilm-smoke/modal/requirements.lock /opt/forge-smoke/requirements.lock
RUN pip install --no-cache-dir --require-hashes --only-binary=:all: -r /opt/forge-smoke/requirements.lock

COPY pyproject.toml README.md LICENSE /opt/forge-source/
COPY src /opt/forge-source/src
RUN pip install --no-cache-dir --no-deps --no-build-isolation /opt/forge-source \
    && pip check \
    && rm -rf /opt/forge-source

COPY examples/learning/minilm-smoke/modal/inference.py /opt/forge-smoke/inference.py
WORKDIR /opt/forge-smoke
ENV HF_HOME=/tmp/huggingface
LABEL org.opencontainers.image.source="https://github.com/MivernLabs/mivern-embed"
