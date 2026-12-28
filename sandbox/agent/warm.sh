#!/usr/bin/env bash
# Fills bayma's cache with what a first session of each of the runtimes it is given makes
# (warm.mjs), as the image is built: at /var/cache/bayma, as the user `agent`, and with the
# directory its sessions' scratch goes in beside it, both of which are linked into each
# session's home as its bayma starts (start.sh). Leaves nothing else: what the runtimes made in
# /tmp least of all, as directories of `agent`'s there would refuse the folder instances, which
# run the image as another user, their own.
set -euo pipefail

mkdir -p /attach/ws/home/.cache /attach/ws/home/.local/share/bayma /attach/ws/workspace
[ -d /var/cache/bayma ] || install -d -o agent -g agent /var/cache/bayma /var/lib/bayma-scratch
ln -s /var/cache/bayma /attach/ws/home/.cache/bayma
ln -s /opt/bayma-data/bayma/toolbelt /attach/ws/home/.local/share/bayma/toolbelt
chown -R -h agent:agent /attach/ws
cd /attach/ws/workspace
HOME=/home/agent USER=agent BAYMA_PAYLOAD_DIR=/opt/bayma/payload setpriv --reuid=agent --regid=agent --init-groups \
  node /warm/warm.mjs "$*" node /opt/bayma/bayma.js mcp-stdio --state-dir /tmp/bayma-warm
rm -rf /attach/ws
find /tmp -mindepth 1 -delete
