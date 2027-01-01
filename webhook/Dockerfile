# The webhook intake's image (src/server.ts): Node and the one Kafka client, on a
# distroless base, as it is what the internet reaches: no shell, no package manager, not
# root. Published as ghcr.io/eaucoin/alasio-webhook by .github/workflows/release.yml, built
# from the repository's root, whose bun.lock pins its packages.
FROM oven/bun:1.5.0@sha256:01967713f1169462f5d7a800801b3371a1061262bb44b9425a9049cee5d8eed8 AS packages
WORKDIR /packages
COPY --parents package.json bun.lock bunfig.toml cli/package.json neon/lake/package.json webhook/package.json packages-*/*/package.json ./
RUN bun install --frozen-lockfile --production --linker hoisted --filter alasio-webhook && rm -f node_modules/alasio-*

FROM gcr.io/distroless/nodejs24-debian12:nonroot@sha256:14d42e2511532589a7c7e01a753667a74fcc96266e137e8125006b87b0c32d0a
LABEL org.opencontainers.image.source=https://github.com/eaucoin/alasio \
      org.opencontainers.image.description="alasio's webhook intake: Telegram's updates, checked, into the log"
WORKDIR /opt/webhook
COPY --from=packages /packages/node_modules node_modules
COPY webhook/package.json ./
COPY webhook/src src
ENV NODE_ENV=production
CMD ["src/server.ts"]
