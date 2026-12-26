# The image session filesystems run: bayma's, with every runtime bayma serves, run as
# the unprivileged user `agent`. No harness runs here: Claude Code and Codex run in alasio
# and reach a session only through its bayma. A pod of a sandbox pool runs it, its
# workspace attached at /attach/ws once it is bound, by the node agent of its node
# (src/node-agent/workspaces.ts): /workspace and /home/agent are links to the workspace's
# own, and its bayma starts once its binding's token is beside it (start.sh).
ARG BAYMA_IMAGE=ghcr.io/eaucoin/bayma:0.15.19@sha256:f44581271abe3c560e6480c3277b0034601333fd6c261e008270aefdcfdacaa1
FROM ${BAYMA_IMAGE}
LABEL org.opencontainers.image.source=https://github.com/eaucoin/alasio \
      org.opencontainers.image.description="alasio's session sandboxes: bayma, run as the unprivileged agent"
RUN usermod --login agent --home /home/agent ubuntu \
 && groupmod --new-name agent ubuntu \
 && rm -rf /home/ubuntu \
 && mkdir -p /attach \
 && ln -s /attach/ws/workspace /workspace \
 && ln -s /attach/ws/home /home/agent
COPY --chmod=0755 start.sh /usr/local/bin/alasio-start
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
# bayma's cache, filled by a first session of each runtime (warm.mjs), at the paths and as the
# user its sessions read it by, and the directory its sessions' scratch goes in: both are
# linked into each session's home as its bayma starts (start.sh). Go removes from its cache
# what was not used for five days, by its files' times, and sets them as it uses one, which in
# a sandbox would copy the file out of the image: times far ahead have it do neither.
COPY warm.mjs /tmp/warm.mjs
RUN mkdir -p /attach/ws/home/.cache /attach/ws/home/.local/share/bayma /attach/ws/workspace /var/cache/bayma /var/lib/bayma-scratch \
 && ln -s /var/cache/bayma /attach/ws/home/.cache/bayma \
 && ln -s /opt/bayma-data/bayma/toolbelt /attach/ws/home/.local/share/bayma/toolbelt \
 && chown -R agent:agent /attach/ws /var/cache/bayma /var/lib/bayma-scratch \
 && cd /attach/ws/workspace \
 && HOME=/home/agent USER=agent BAYMA_PAYLOAD_DIR=/opt/bayma/payload setpriv --reuid=agent --regid=agent --init-groups \
      node /tmp/warm.mjs node /opt/bayma/bayma.js mcp-stdio --state-dir /tmp/bayma-warm \
 && find /var/cache/bayma/go/build -type f -exec touch --date=2100-01-01 {} + \
 && rm -rf /attach/ws /tmp/bayma-warm /tmp/warm.mjs
