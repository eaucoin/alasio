# alasio's image with the end-to-end run's stand-ins for its harnesses in it, Codex's
# (./codex-stand-in.ts) and Claude Code's (./claude-stand-in.ts), which the run's install
# has alasio run as Codex and as Claude Code (test/e2e/harness.ts). Built from the repository's
# root, on the alasio image the run built, or on a release's: --build-arg ALASIO=<that image>. Each
# stand-in is one file, all it imports in it, which the image's Node runs: the image has no package
# of alasio's to import.
ARG ALASIO

FROM oven/bun:1.5.0@sha256:01967713f1169462f5d7a800801b3371a1061262bb44b9425a9049cee5d8eed8 AS stand-ins
WORKDIR /packages
COPY --parents package.json bun.lock bunfig.toml cli/package.json neon/lake/package.json webhook/package.json packages-*/*/package.json ./
RUN bun install --frozen-lockfile --ignore-scripts --linker hoisted --filter alasio-server
COPY --parents packages-clients/*/src packages-core/*/src packages-generated/*/src src test ./
RUN for name in codex claude; do \
      bun build --target node --outfile "/stand-ins/$name-stand-in" "test/e2e/$name-stand-in.ts" \
        && chmod 755 "/stand-ins/$name-stand-in" || exit 1; \
    done

FROM ${ALASIO}
COPY --from=stand-ins /stand-ins/ /opt/alasio/stand-ins/
