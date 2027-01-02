# The lake's image: its program, compiled ahead of time, which is the loader, the telemetry's intake, a reader and the rest
# (src/program.ts); DuckDB's library, which it loads; and the DuckDB extensions the lake loads, installed here so none is ever
# fetched at run time. The base is glibc Debian, as DuckDB's library is built for glibc. Published as
# ghcr.io/eaucoin/alasio-lake by .github/workflows/release.yml, built from the repository's root, whose bun.lock pins its packages.
FROM oven/bun:1.5.0@sha256:01967713f1169462f5d7a800801b3371a1061262bb44b9425a9049cee5d8eed8 AS packages
WORKDIR /packages
COPY --parents package.json bun.lock bunfig.toml cli/package.json neon/lake/package.json webhook/package.json packages-*/*/package.json ./
RUN bun install --frozen-lockfile --ignore-scripts --linker hoisted --filter alasio-neon-lake
# The extensions before the rest of the code, so a code change installs none again.
COPY --parents neon/lake/src/extensions.ts neon/lake/src/install-extensions.ts ./
RUN bun neon/lake/src/install-extensions.ts /extensions && chmod -R a+rX /extensions

# The program, compiled with the Bun that bun.lock pins, which asks no more of a processor than x86-64 does.
FROM packages AS program
COPY tsconfig.json ./
COPY --parents neon/lake/src packages-core/kafka-codecs/src ./
RUN bun compile --no-script neon/lake/src/program.ts --target bun-linux-x64-baseline \
      --compile-executable-path node_modules/@oven/bun-linux-x64-baseline/bin/bun \
      --external '@duckdb/node-bindings-*' --outfile /lake

FROM debian:bookworm-slim@sha256:8fc23199a66929a35c183c2592c022cd5a99f07fd512fc0e1b9cee4b7329fe2c
LABEL org.opencontainers.image.source=https://github.com/eaucoin/alasio \
      org.opencontainers.image.description="alasio's analytics lake: DuckLake loaded from alasio's Neon"

WORKDIR /opt/lake
COPY --from=packages --parents /packages/./node_modules/@duckdb/node-bindings-linux-x64 ./
COPY --from=packages /extensions extensions
COPY --from=program /lake lake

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
# DuckDB's library is found in NODE_PATH: a compiled program looks for what is not in it nowhere else.
ENV LAKE_EXTENSION_DIRECTORY=/opt/lake/extensions NODE_PATH=/opt/lake/node_modules NODE_ENV=production \
    DUCKDB_JE_MALLOC_CONF=dirty_decay_ms:0,muzzy_decay_ms:0
CMD ["/opt/lake/lake", "loader"]
