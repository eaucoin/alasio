# The lake service's image (src/service.ts): Node, DuckDB's Node API, and the DuckDB
# extensions the lake loads, installed here so none is ever fetched at run time. The
# base is glibc Debian because DuckDB's Node bindings are built for glibc. Published as
# ghcr.io/eaucoin/alasio-lake by .github/workflows/release.yml, built from the repository's
# root, whose bun.lock pins its packages.
FROM oven/bun:1.5.0@sha256:01967713f1169462f5d7a800801b3371a1061262bb44b9425a9049cee5d8eed8 AS packages
WORKDIR /packages
COPY --parents package.json bun.lock bunfig.toml cli/package.json neon/lake/package.json webhook/package.json packages-*/*/package.json ./
RUN bun install --frozen-lockfile --production --linker hoisted --filter alasio-neon-lake && rm -f node_modules/alasio-*

FROM node:24.14.0-bookworm-slim@sha256:d8e448a56fc63242f70026718378bd4b00f8c82e78d20eefb199224a4d8e33d8
LABEL org.opencontainers.image.source=https://github.com/eaucoin/alasio \
      org.opencontainers.image.description="alasio's analytics lake: DuckLake loaded from alasio's Neon"

WORKDIR /opt/lake
COPY neon/lake/package.json ./
COPY --from=packages /packages/node_modules node_modules

# The extensions before the rest of the code, so a code change rebuilds only the last layer.
COPY neon/lake/src/extensions.ts neon/lake/src/install-extensions.ts src/
RUN node src/install-extensions.ts /opt/lake/extensions && chmod -R a+rX /opt/lake/extensions

COPY neon/lake/src src
# DuckDB's allocator, the jemalloc it is built with, gives back the pages it frees at once
# rather than over its default second: most of what a load, a pass or a query allocates is
# outside DuckDB's buffer manager, and so its memory limit, and the pages each batch freed
# were kept for the next. Measured in CI on a box-shaped lake's reload (its 468 MiB file of
# 160 641 entries lost), the process held 791-830 MiB at its peak, and 780-873 MiB reloading
# one twice the size; with this, 304-342 MiB, at a fifth to a third more CPU. A decay of
# 10, 100 or 250 ms bounds almost nothing (698-817 MiB): jemalloc purges decaying pages
# lazily, as it next allocates, and the next batch takes them first; so 0. A reader's dashboard
# queries hold 133-187 MiB rather than 179-242, at an eighth to a quarter more CPU and about
# the same time.
ENV LAKE_EXTENSION_DIRECTORY=/opt/lake/extensions NODE_ENV=production \
    DUCKDB_JE_MALLOC_CONF=dirty_decay_ms:0,muzzy_decay_ms:0
CMD ["node", "src/service.ts"]
