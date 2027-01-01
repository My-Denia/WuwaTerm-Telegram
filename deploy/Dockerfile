FROM python:3.11-slim AS build
WORKDIR /src
COPY pyproject.toml uv.lock README.md LICENSE PROVENANCE.md ./
RUN pip install --no-cache-dir uv==0.11.3 \
    && uv lock --check \
    && uv export --locked --format requirements-txt --no-emit-project --output-file /tmp/requirements.lock
COPY src ./src
RUN pip wheel --no-cache-dir --no-deps --wheel-dir /dist .

FROM python:3.11-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
# Chat settings and channel state; mount a persistent volume here (deploy/docker-compose.yml mounts state/).
ENV WUWATERM_STATE_DIR=/app/state
WORKDIR /app
COPY --from=build /tmp/requirements.lock ./
RUN pip install --no-cache-dir --no-deps --require-hashes -r requirements.lock
RUN --mount=type=bind,from=build,source=/dist,target=/dist \
    pip install --no-cache-dir --no-deps /dist/*.whl && pip check

ARG WUWATERM_SOURCE_REVISION=""
# A build-supplied source revision is a claim, not proof of what was installed.
RUN python -c 'import pathlib,re,sys; r=sys.argv[1]; assert not r or re.fullmatch("[0-9a-f]{40}", r), "invalid source revision"; pathlib.Path("/app/.build-revision").write_text(r, encoding="ascii")' "$WUWATERM_SOURCE_REVISION"
LABEL org.opencontainers.image.revision="$WUWATERM_SOURCE_REVISION"

ENTRYPOINT ["wuwaterm-telegram"]
# --db only locates state files left beside a database by older releases.
CMD ["--db", "/app/data/terms.db"]
