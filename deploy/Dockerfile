# syntax=docker/dockerfile:1
#
# The herdlake image. Build it from the repository root:
#   docker build -f deploy/Dockerfile -t herdlake:local .
# or let deploy/compose.yml build it.
#
# The DuckDB extensions the lake uses (ducklake, postgres, httpfs, parquet)
# are installed at build time into HERDLAKE_EXTENSION_DIR, so the running
# container never downloads anything.

FROM rust:1.97-bookworm AS build
# Parallel compile jobs. The bundled DuckDB is large C++ and each job can
# take 1.5 to 2.5 GB at its peak, so the default of 2 fits a Docker VM with
# 8 GB that also runs other containers (one job per core ran such a VM out
# of memory and the kernel killed unrelated containers). Check the VM's
# memory with `docker info --format '{{.MemTotal}}'` and raise it with
# `--build-arg CARGO_BUILD_JOBS=<n>` (compose: HERDLAKE_BUILD_JOBS) only
# when about 2.5 GB per job are free.
ARG CARGO_BUILD_JOBS=2
ENV CARGO_BUILD_JOBS=${CARGO_BUILD_JOBS}
WORKDIR /src
# Only the Cargo workspace: edits elsewhere (deploy files, docs, scripts)
# keep the cached build, and nothing else (such as a .env) reaches a layer.
COPY Cargo.toml Cargo.lock ./
COPY crates crates
COPY validation validation
# The build tree is removed in the same step, which keeps gigabytes out of
# the local build cache.
RUN cargo build --release --locked -p herdlake \
    && install -s -m 0755 target/release/herdlake /usr/local/bin/herdlake \
    && rm -rf target /usr/local/cargo/registry
# Extensions are built per platform: installing them with the binary just
# built picks the ones for the runtime image's DuckDB version and platform.
ENV HERDLAKE_EXTENSION_DIR=/opt/herdlake/extensions
RUN herdlake extensions install

FROM debian:bookworm-slim
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --system --gid 10001 herdlake \
    && useradd --system --uid 10001 --gid herdlake --home-dir /var/lib/herdlake \
        --shell /usr/sbin/nologin herdlake \
    && mkdir -p /etc/herdlake /var/lib/herdlake/lake /var/lib/herdlake/demo \
    && chown -R herdlake:herdlake /var/lib/herdlake
COPY --from=build /usr/local/bin/herdlake /usr/local/bin/herdlake
COPY --from=build /opt/herdlake/extensions /opt/herdlake/extensions
COPY LICENSE LICENSE-APACHE /usr/share/doc/herdlake/
ENV HERDLAKE_EXTENSION_DIR=/opt/herdlake/extensions
USER herdlake
# `herdlake <command>` without -c reads ./herdlake.toml: mount the
# configuration at /etc/herdlake/herdlake.toml. Keep the lake's data
# directory elsewhere (for example /var/lib/herdlake/lake).
WORKDIR /etc/herdlake
EXPOSE 8080 5433
# The health check calls /healthz on HERDLAKE_HEALTH_PORT, which must be the
# port of server.listen inside the container (8080 in the compose
# configuration). Set it when your configuration listens elsewhere, for
# example `docker run -e HERDLAKE_HEALTH_PORT=9000`.
ENV HERDLAKE_HEALTH_PORT=8080
HEALTHCHECK --interval=10s --timeout=5s --start-period=60s --retries=3 \
    CMD ["bash", "-c", "exec 3<>/dev/tcp/127.0.0.1/${HERDLAKE_HEALTH_PORT} && printf 'GET /healthz HTTP/1.0\\r\\n\\r\\n' >&3 && head -n 1 <&3 | grep -q ' 200 '"]
CMD ["herdlake", "serve", "-c", "/etc/herdlake/herdlake.toml"]
