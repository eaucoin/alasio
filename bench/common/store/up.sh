#!/usr/bin/env bash
# A store on the runner, beside alasio's, which the store's measures compare alasio's with
# (bench/alasio/store.ts): SeaweedFS 4.54, the release alasio bundles, in one of three topologies,
# its S3 gateway on :8333, its data in $1, one bucket `snapshots`, its masters' settings alasio's (a
# volume of 1 GiB, compacted once a tenth of it is deleted); and toxiproxy v2.13.0, its API on
# :8474, which shape.ts puts a profile on. The topology $3:
# - single (the default): one `weed server -s3`, the others' store of the memo;
# - split: a master, a volume server, a filer and an S3 gateway (`weed s3`), each a process of its
#   own, as alasio's topology is (the gateway reaching the filer over gRPC);
# - filer-s3: a master, a volume server and a filer that serves S3 itself (`weed filer -s3`).
# toxiproxy listens on :28333, as SeaweedFS takes its S3 port plus 10000 for the gateway's gRPC.
# Writes $1/store.env: the variables s3.ts and probe.ts read, the endpoint the profile $2's
# (the store itself for local, toxiproxy's :28333 otherwise); and $1/containers: the store's
# containers, one a line.
#
#   bench/common/store/up.sh <data dir> <profile> [single|split|filer-s3]
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
data=$1
profile=$2
topology=${3:-single}
SEAWEEDFS=chrislusf/seaweedfs:4.54@sha256:4b42c212543a0acd4c0e675215ecdcaf62a186ef98def76c7e12701871222d15
TOXIPROXY=ghcr.io/shopify/toxiproxy:2.13.0

mkdir -p "$data/seaweedfs"
key=$(openssl rand -hex 16)
secret=$(openssl rand -hex 32)
cat >"$data/s3.json" <<EOF
{"identities": [{"name": "bench", "credentials": [{"accessKey": "$key", "secretKey": "$secret"}], "actions": ["Admin", "Read", "Write", "List", "Tagging"]}]}
EOF
# A part of the store, the container `bench-sw-$1` of `weed $2...`, the image's entrypoint passed
# by, as it adds arguments of its own to some commands.
part() {
  local name=bench-sw-$1
  shift
  docker run --detach --name "$name" --network host --entrypoint /usr/bin/weed \
    --volume "$data/seaweedfs:/data" --volume "$data/s3.json:/etc/seaweedfs/s3.json:ro" "$SEAWEEDFS" "$@" >/dev/null
  echo "$name" >>"$data/containers"
}
: >"$data/containers"
master=(master -ip=127.0.0.1 -ip.bind=0.0.0.0 -mdir=/data/master -volumeSizeLimitMB=1024 -garbageThreshold=0.1)
volume=(volume -mserver=127.0.0.1:9333 -ip=127.0.0.1 -ip.bind=0.0.0.0 -dir=/data/volume -max=0)
filer=(filer -master=127.0.0.1:9333 -ip=127.0.0.1 -ip.bind=0.0.0.0 -defaultStoreDir=/data/filer)
s3=(-port=8333 -config=/etc/seaweedfs/s3.json)
mkdir -p "$data/seaweedfs/master" "$data/seaweedfs/volume" "$data/seaweedfs/filer"
case "$topology" in
  single)
    part server server -dir=/data -ip=127.0.0.1 -ip.bind=0.0.0.0 -master.volumeSizeLimitMB=1024 -master.garbageThreshold=0.1 -volume.max=0 \
      -s3 -s3.port=8333 -s3.config=/etc/seaweedfs/s3.json
    ;;
  split)
    part master "${master[@]}"
    part volume "${volume[@]}"
    part filer "${filer[@]}"
    part s3 s3 -filer=127.0.0.1:8888 -ip.bind=0.0.0.0 "${s3[@]}"
    ;;
  filer-s3)
    part master "${master[@]}"
    part volume "${volume[@]}"
    part filer "${filer[@]}" -s3 -s3.port=8333 -s3.config=/etc/seaweedfs/s3.json
    ;;
  *)
    echo "no topology $topology: single, split or filer-s3" >&2
    exit 2
    ;;
esac
docker run --detach --name bench-toxiproxy --network host "$TOXIPROXY" -host 0.0.0.0 -port 8474 >/dev/null

endpoint=http://127.0.0.1:8333
[ "$profile" = local ] || endpoint=http://127.0.0.1:28333
cat >"$data/store.env" <<EOF
S3_ENDPOINT=$endpoint
S3_BUCKET=snapshots
S3_REGION=us-east-1
AWS_ACCESS_KEY_ID=$key
AWS_SECRET_ACCESS_KEY=$secret
EOF

for _ in $(seq 120); do
  if curl --silent --output /dev/null http://127.0.0.1:8333 && curl --silent --output /dev/null http://127.0.0.1:8474/version; then break; fi
  sleep 1
done
node "$here/shape.ts" --profile "$profile" --upstream 127.0.0.1:8333 --listen 0.0.0.0:28333
set -a
. "$data/store.env"
set +a
# Its S3 API takes a bucket a few seconds after it answers.
for attempt in $(seq 30); do
  node "$here/s3.ts" mkbucket && break
  [ "$attempt" -lt 30 ] || exit 1
  sleep 2
done
