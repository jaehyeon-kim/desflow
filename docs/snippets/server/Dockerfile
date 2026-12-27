FROM ghcr.io/jaehyeon-kim/desflow:1.11.0
USER root
COPY --from=ghcr.io/astral-sh/uv:0.11 /uv /bin/uv
RUN uv pip install --python /opt/desflow --no-cache scikit-learn
USER desflow
