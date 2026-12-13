FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
# Chat settings and channel state; mount a persistent volume here (deploy/docker-compose.yml mounts state/).
ENV WUWATERM_STATE_DIR=/app/state
WORKDIR /app
# The reviewed lock is absent from an explicit local-Core context (see below).
COPY pyproject.toml requirements.lock core-lock.json* ./
COPY scripts ./scripts
COPY src/wuwaterm_telegram/core_compat.py ./src/wuwaterm_telegram/core_compat.py
COPY wheels ./wheels

# Optional for a build supplied with an offline dependency wheelhouse.
ARG PIP_NO_INDEX
ARG PIP_FIND_LINKS
ARG WUWATERM_SOURCE_REVISION=""
# Empty: the reviewed core-lock.json decides the Core wheel. Non-empty: an
# explicit local Core whose bytes must hash to this value; the context then has
# no lock. Set by scripts/prepare_docker_context.py --local-core-wheel.
ARG CORE_WHEEL_SHA256=""

# A build-supplied source revision is a claim, not proof tying the wheel to it.
RUN python -c 'import pathlib,re,sys; r=sys.argv[1]; assert not r or re.fullmatch("[0-9a-f]{40}", r), "invalid source revision"; pathlib.Path("/app/.build-revision").write_text(r, encoding="ascii")' "$WUWATERM_SOURCE_REVISION"
LABEL org.opencontainers.image.revision="$WUWATERM_SOURCE_REVISION"

# The context builder verifies every wheel. Repeat the checks inside the image
# before pip sees any artifact, then install the wheels and the locked runtime
# dependency hashes. The native kernel wheel is present whenever the context
# carries wheels/native.filename: the reviewed lock requires it, an explicit
# local build may supply it with --local-native-wheel.
RUN core="$(cat wheels/core.filename)" && telegram="$(cat wheels/telegram.filename)" && \
    telegram_sha="$(cat wheels/telegram.sha256)" && \
    native=""; test ! -f wheels/native.filename || native="$(cat wheels/native.filename)"; \
    local_native_args=""; test -z "$native" || local_native_args="--local-native-wheel wheels/$native --local-native-sha256 $(cat wheels/native.sha256)"; \
    locked_native_args=""; test -z "$native" || locked_native_args="--native wheels/$native"; \
    if [ -n "$CORE_WHEEL_SHA256" ]; then \
      { test ! -e core-lock.json || { echo "a local Core build must not carry core-lock.json" >&2; exit 1; }; } && \
      python scripts/install_verified.py --local-core-wheel "wheels/$core" \
        --local-core-sha256 "$CORE_WHEEL_SHA256" \
        --telegram "wheels/$telegram" --telegram-sha256 "$telegram_sha" $local_native_args; \
    else \
      python scripts/install_verified.py --lock core-lock.json --core "wheels/$core" \
        --telegram "wheels/$telegram" --telegram-sha256 "$telegram_sha" $locked_native_args; \
    fi && \
    python -m pip check && \
    test -z "$native" || python -c 'from wuwaterm.native_kernel import native_kernel_available; assert native_kernel_available()'

# Keep this the last RUN: it may only add the report, so a consumer can prove from
# the image layers that nothing it describes changed afterwards. The probe itself
# was copied above (/app/scripts/install_probe.py), in an earlier layer.
RUN native=""; test ! -f wheels/native.filename || native="$(cat wheels/native.filename)"; \
    dist_args="--dist wuwaterm --dist wuwaterm-telegram"; \
    test -z "$native" || dist_args="--dist wuwaterm --dist wuwaterm-telegram --dist wuwaterm-text-kernel"; \
    python -I -B scripts/install_probe.py --product telegram $dist_args \
    --out /usr/local/share/wuwaterm/install-probe.json

ENTRYPOINT ["wuwaterm-telegram"]
CMD ["--db", "/app/data/terms.db"]
