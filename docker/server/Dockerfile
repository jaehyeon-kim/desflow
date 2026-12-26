# The desflow server and its workers. scripts/build_image.sh prepares the build context:
# the wheel, and requirements.txt with the versions of uv.lock, which the tests ran with.
#
# 3.14 is the newest Python for which every package of desflow[all] has a wheel. On 3.15,
# aiokafka, pyiceberg and zstandard are built from source.
FROM python:3.14-slim AS build
COPY --from=ghcr.io/astral-sh/uv:0.11 /uv /bin/uv
COPY requirements.txt *.whl /build/
RUN uv venv /opt/desflow \
    && uv pip install --python /opt/desflow --no-cache --compile-bytecode \
        --only-binary :all: -r /build/requirements.txt \
    && uv pip install --python /opt/desflow --no-cache --compile-bytecode --no-deps \
        /build/*.whl

FROM python:3.14-slim
LABEL org.opencontainers.image.source="https://github.com/jaehyeon-kim/desflow"
LABEL org.opencontainers.image.description="The desflow simulation server and its workers"
LABEL org.opencontainers.image.licenses="MIT"

# tini passes the stop signal on, and collects the processes that a model leaves behind
RUN apt-get update \
    && apt-get install -y --no-install-recommends tini \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --uid 1000 --create-home desflow \
    && install -d -o desflow -g desflow /data
COPY --from=build /opt/desflow /opt/desflow

ENV PATH=/opt/desflow/bin:$PATH \
    PYTHONUNBUFFERED=1 \
    DESFLOW_WORK_DIR=/data
USER desflow
WORKDIR /home/desflow
# The database, the simulations and the files of the runs, unless the settings place them
# elsewhere
VOLUME /data
EXPOSE 8090
ENTRYPOINT ["tini", "--"]
# It listens for other machines, so it asks for a DESFLOW_PASSWORD. A worker is the same
# image with the command `desflow worker`
CMD ["desflow", "serve", "--host", "0.0.0.0", "--port", "8090"]
