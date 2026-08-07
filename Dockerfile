# syntax=docker/dockerfile:1
#
# Two stages, and the split is the whole point: everything needed to *build*
# an environment — uv, a resolver, a compiler toolchain if a wheel needs one —
# is thrown away, and the runtime image receives a directory of installed
# packages and nothing else. The result carries no package manager, no lock
# file, and no build tooling for an attacker to reach for.
#
# Reproducibility comes from three decisions rather than from a promise:
# the base images are pinned to a specific patch tag, uv is pinned to a
# version, and `uv sync --frozen` refuses to resolve anything — it installs
# exactly what `uv.lock` records or it fails. Two builds of one commit
# install byte-identical dependencies.

# ---------------------------------------------------------------------------
# Stage 1 — build the virtual environment
# ---------------------------------------------------------------------------
FROM ghcr.io/astral-sh/uv:0.9.5-python3.13-bookworm-slim AS builder

# Never resolve; never touch a system Python; keep the venv inside the project
# so the copy into the runtime stage is one predictable path.
ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PROJECT_ENVIRONMENT=/opt/crawler/.venv

WORKDIR /src

# Dependencies first, and *only* the two files that describe them. This layer
# is the expensive one and it is invalidated only when a dependency actually
# changes — editing a source file re-runs the copy below and nothing else.
# `--no-install-project` is what keeps the two apart.
COPY pyproject.toml uv.lock ./
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --frozen --no-dev --no-install-project

# Then the project itself. `--no-editable` installs a real copy rather than a
# link back to /src, which does not exist in the runtime image.
COPY src/ ./src/
COPY README.md ./
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --frozen --no-dev --no-editable

# ---------------------------------------------------------------------------
# Stage 2 — the runtime image
# ---------------------------------------------------------------------------
FROM python:3.13-slim-bookworm AS runtime

# Read by `crawler --version` and by the OCI labels below; supplied by the
# build so the image can state which commit it came from.
ARG VERSION=1.1.0
ARG VCS_REF=unknown
ARG BUILD_DATE=unknown

LABEL org.opencontainers.image.title="distributed-web-crawler" \
      org.opencontainers.image.description="A distributed web crawler coordinated through Redis, consistent hashing, and per-domain rate limiting." \
      org.opencontainers.image.version="${VERSION}" \
      org.opencontainers.image.revision="${VCS_REF}" \
      org.opencontainers.image.created="${BUILD_DATE}" \
      org.opencontainers.image.licenses="MIT" \
      org.opencontainers.image.source="https://github.com/tarun89034/Distributed-Web-Crawler-with-Cluster-Wide-Adaptive-Politeness-Enforcement"

# PYTHONUNBUFFERED matters more than it looks: without it a crashing container
# can exit with its last log lines still sitting in a pipe buffer, which is
# precisely the output needed to explain the crash.
ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PATH="/opt/crawler/.venv/bin:$PATH"

# Container defaults that differ from the application's own. Both of the
# application's defaults are *deliberately* loopback — exposing a node should
# be a decision, not an accident — and inside a container the network namespace
# has already made that decision. Setting them here keeps the reasoning in the
# image, where it belongs, rather than in the configuration schema, which has
# no idea it is in a container.
ENV CRAWLER_OBSERVABILITY_LISTEN_HOST=0.0.0.0 \
    CRAWLER_FORWARDING_LISTEN_HOST=0.0.0.0 \
    CRAWLER_REDIS_HOST=redis

# A fixed uid, not just a name: a volume mounted for the frontier journal is
# owned by a number on the host, and a name that resolves differently between
# image builds makes that ownership unpredictable.
RUN groupadd --system --gid 10001 crawler \
 && useradd --system --uid 10001 --gid crawler --home-dir /var/lib/crawler --shell /usr/sbin/nologin crawler \
 && mkdir -p /var/lib/crawler \
 && chown crawler:crawler /var/lib/crawler

COPY --from=builder --chown=root:root /opt/crawler/.venv /opt/crawler/.venv

USER crawler
WORKDIR /var/lib/crawler

# Where a durable frontier journal lands if one is switched on. The directory
# is a declared volume so the journal survives the container, and it is *per
# node* — two nodes sharing one would each recover the other's URLs and crawl
# domains they do not own.
VOLUME ["/var/lib/crawler"]
ENV CRAWLER_FRONTIER_PATH=/var/lib/crawler/frontier.db

# The observability endpoint; the forwarding endpoint peers deliver to.
EXPOSE 9100 8900

# Probes the endpoint over HTTP rather than reading state directly, because
# that is the only version that also proves the server is up. Python is
# already here, so this costs no extra package — installing curl for a health
# check would add a network client to the image for the sake of one request.
#
# `/health` answers 200 for `degraded` on purpose: a node that cannot reach
# Redis is degraded and still crawling what it owns, and a probe that failed
# there would restart every node in the cluster at once for a fault in a
# component none of them contains.
HEALTHCHECK --interval=30s --timeout=5s --start-period=20s --retries=3 \
    CMD ["python", "-c", "import urllib.request, sys; sys.exit(0 if urllib.request.urlopen('http://127.0.0.1:9100/health', timeout=4).status == 200 else 1)"]

# Exec form, and no shell wrapper anywhere above it. The crawler installs
# SIGTERM and SIGINT handlers and stops in five ordered phases — quiesce,
# drain, flush, close, withdraw the heartbeat — and every one of those is lost
# if a shell sits at PID 1 and swallows the signal. `docker stop` reaches the
# Python process directly, which is what makes the documented shutdown the one
# that actually runs.
ENTRYPOINT ["crawler"]
CMD ["serve"]
