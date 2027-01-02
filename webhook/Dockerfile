# The webhook intake's image (src/server.ts): one program, compiled ahead of time, on a distroless base, as it is what the
# internet reaches: no shell, no package manager, not root. Published as ghcr.io/eaucoin/alasio-webhook by
# .github/workflows/release.yml, built from the repository's root, whose bun.lock pins its packages.
FROM oven/bun:1.5.0@sha256:01967713f1169462f5d7a800801b3371a1061262bb44b9425a9049cee5d8eed8 AS program
WORKDIR /packages
COPY --parents package.json bun.lock bunfig.toml cli/package.json neon/lake/package.json webhook/package.json packages-*/*/package.json ./
RUN bun install --frozen-lockfile --ignore-scripts --linker hoisted --filter alasio-webhook
COPY tsconfig.json ./
COPY --parents packages-core/kafka-codecs/src webhook/src ./
# With the Bun that bun.lock pins, which asks no more of a processor than x86-64 does.
RUN bun compile --no-script webhook/src/server.ts --target bun-linux-x64-baseline \
      --compile-executable-path node_modules/@oven/bun-linux-x64-baseline/bin/bun --outfile /webhook

FROM gcr.io/distroless/base-debian12:nonroot@sha256:7f0c72cd138b442ae0deeb69c08b1acf5525439ba251a49ad93c320a061567e5
LABEL org.opencontainers.image.source=https://github.com/eaucoin/alasio \
      org.opencontainers.image.description="alasio's webhook intake: Telegram's updates, checked, into the log"
COPY --from=program /webhook /opt/webhook/webhook
ENV NODE_ENV=production
CMD ["/opt/webhook/webhook"]
