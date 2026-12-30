# The image session filesystems run: bayma's, with every runtime bayma serves, run as
# the unprivileged user `agent`. No harness runs here: Claude Code and Codex run in alasio
# and reach a session only through its bayma. A pod of a sandbox pool runs it, its
# workspace attached at /attach/ws once it is bound, by the node agent of its node
# (src/node-agent/workspaces.ts): /workspace and /home/agent are links to the workspace's
# own, and its bayma starts once its binding's token is beside it (start.sh).
ARG BAYMA_IMAGE=ghcr.io/eaucoin/bayma:0.15.21@sha256:e81a3d345ace84feea89dac755dbf3311d1778917e085ef0092f9abe76ac3de9
FROM ${BAYMA_IMAGE}
LABEL org.opencontainers.image.source=https://github.com/eaucoin/alasio \
      org.opencontainers.image.description="alasio's session sandboxes: bayma, run as the unprivileged agent"
RUN usermod --login agent --home /home/agent ubuntu \
 && groupmod --new-name agent ubuntu \
 && rm -rf /home/ubuntu \
 && mkdir -p /attach \
 && ln -s /attach/ws/workspace /workspace \
 && ln -s /attach/ws/home /home/agent
# bayma installs its toolbelt (its own fixed set of tools, ~25k files) under
# $XDG_DATA_HOME, where a server that finds none of its version installs it in the
# background. Onto every new session's workspace that copy would take minutes, so it is
# installed here once, by bayma's own installer, and each session's
# ~/.local/share/bayma/toolbelt is a link to it, made as its bayma starts (start.sh).
# bayma finds its version current there and copies nothing.
RUN mkdir -p /tmp/bayma-build \
 && XDG_DATA_HOME=/opt/bayma-data HOME=/tmp/bayma-build BAYMA_PAYLOAD_DIR=/opt/bayma/payload \
      node /opt/bayma/bayma.js install-toolbelt \
 && chown -R agent:agent /opt/bayma-data \
 && rm -rf /tmp/bayma-build
# bayma's cache, filled by a first session of each runtime (warm.sh), at the paths and as the
# user its sessions read it by: a layer for each language a node keeps only while its sessions
# use it (src/node-agent/languages.ts), and one for the rest.
RUN --mount=type=bind,target=/warm bash /warm/warm.sh bun python c cpp lean
RUN --mount=type=bind,target=/warm bash /warm/warm.sh dotnet-script
RUN --mount=type=bind,target=/warm bash /warm/warm.sh rust
# Go removes from its cache what was not used for five days, by its files' times, and sets them
# as it uses one, which in a sandbox would copy the file out of the image: times far ahead have
# it do neither.
RUN --mount=type=bind,target=/warm bash /warm/warm.sh go \
 && find /var/cache/bayma/go/build -type f -exec touch --date=2100-01-01 {} +
COPY --chmod=0755 start.sh /usr/local/bin/alasio-start
