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
# And for split, alasio's settings $4, words separated by ',', each one of alasio's deployment
# (cli/src/manifests/object-store.ts), to tell what each costs:
# - bridge: the parts on a network of their own, each in its own network namespace, reached through
#   a bridge, as pods are on a node, rather than on the host's;
# - sysctls: the gateway's kernel buffers per connection alasio's (GATEWAY_SYSCTLS; needs bridge);
# - memlimit: each part's memory limit alasio's, and the gateway's Go memory limit (GOMEMLIMIT); with
#   volume<N>g, the volume server's N GiB rather than alasio's 2 GiB;
# - tls: the store's gRPC mutual TLS, each part presenting a certificate of its own, of one
#   authority, and taking only its peers' (security.toml), and the filers' JWT signing keys.
# toxiproxy listens on :28333, as SeaweedFS takes its S3 port plus 10000 for the gateway's gRPC.
# Writes $1/store.env: the variables s3.ts and probe.ts read, the endpoint the profile $2's
# (the store itself for local, toxiproxy's :28333 otherwise); and $1/containers: the store's
# containers, one a line.
#
#   bench/common/store/up.sh <data dir> <profile> [single|split|filer-s3] [bridge,sysctls,memlimit,tls]
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
data=$1
profile=$2
topology=${3:-single}
settings=",${4:-},"
SEAWEEDFS=chrislusf/seaweedfs:4.54@sha256:4b42c212543a0acd4c0e675215ecdcaf62a186ef98def76c7e12701871222d15
TOXIPROXY=ghcr.io/shopify/toxiproxy:2.13.0
NETWORK=bench-store
has() { [[ $settings == *",$1,"* ]]; }
# The volume server's memory limit with memlimit: alasio's 2 GiB, or the size of a word volume<N>g.
volume_memory=2g
[[ $settings =~ ,volume([0-9]+)g, ]] && volume_memory=${BASH_REMATCH[1]}g
if [ "$settings" != ",," ] && [ "$topology" != split ]; then
  echo "settings are split's alone" >&2
  exit 2
fi
if has sysctls && ! has bridge; then
  echo "sysctls needs bridge: a container on the host's network has the host's" >&2
  exit 2
fi

mkdir -p "$data/seaweedfs" "$data/config"
key=$(openssl rand -hex 16)
secret=$(openssl rand -hex 32)
cat >"$data/config/s3.json" <<EOF
{"identities": [{"name": "bench", "credentials": [{"accessKey": "$key", "secretKey": "$secret"}], "actions": ["Admin", "Read", "Write", "List", "Tagging"]}]}
EOF

# Each part's address: its own on the bridge, the host's loopback otherwise.
declare -A at=([master]=127.0.0.1 [volume]=127.0.0.1 [filer]=127.0.0.1 [s3]=127.0.0.1)
if has bridge; then
  docker network create --subnet 172.30.0.0/24 "$NETWORK" >/dev/null
  at=([master]=172.30.0.2 [volume]=172.30.0.3 [filer]=172.30.0.4 [s3]=172.30.0.5)
fi

# alasio's security.toml (storeSecurityToml), with a certificate for each part, as the stack's setup
# makes them: each part's common name its own, each server taking its peers' alone (PEERS).
if has tls; then
  tls=$data/config/tls
  mkdir -p "$tls"
  openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -days 2 -subj /CN=bench-store-ca \
    -keyout "$tls/ca.key" -out "$tls/ca.crt" 2>/dev/null
  for name in master volume filer s3; do
    openssl req -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -subj "/CN=$name" \
      -keyout "$tls/$name.key" -out "$tls/$name.csr" 2>/dev/null
    printf 'subjectAltName=DNS:%s,IP:%s\nextendedKeyUsage=serverAuth,clientAuth\n' "$name" "${at[$name]}" >"$tls/$name.ext"
    openssl x509 -req -in "$tls/$name.csr" -CA "$tls/ca.crt" -CAkey "$tls/ca.key" -CAcreateserial -days 2 \
      -extfile "$tls/$name.ext" -out "$tls/$name.crt" 2>/dev/null
  done
  chmod -R a+rX "$tls"
  signing=$(openssl rand -hex 32)
fi
# The security.toml of the part $1: its own certificate in every section.
security() {
  local name=$1
  section() {
    printf '[grpc.%s]\ncert = "/etc/seaweedfs/tls/%s.crt"\nkey = "/etc/seaweedfs/tls/%s.key"\n' "$1" "$name" "$name"
    [ -z "${2:-}" ] || printf 'allowed_commonNames = "%s"\n' "$2"
    printf '\n'
  }
  printf '[grpc]\nca = "/etc/seaweedfs/tls/ca.crt"\n\n'
  section master master,volume,filer,s3
  section volume volume,master,filer,s3
  section filer filer,s3
  section s3 lifecycle
  section client
}

# A part of the store, the container `bench-sw-$1` of `weed $2...`, the image's entrypoint passed
# by, as it adds arguments of its own to some commands; with alasio's memory limits if memlimit,
# its security.toml if tls, and the gateway's sysctls if sysctls.
part() {
  local name=$1
  shift
  local options=(--detach --name "bench-sw-$name" --entrypoint /usr/bin/weed --volume "$data/seaweedfs:/data")
  if has bridge; then
    options+=(--network "$NETWORK" --ip "${at[$name]}")
  else
    options+=(--network host)
  fi
  if has tls; then
    security "$name" >"$data/config/security-$name.toml"
    options+=(--volume "$data/config/security-$name.toml:/etc/seaweedfs/security.toml:ro" --volume "$data/config/tls:/etc/seaweedfs/tls:ro")
    [ "$name" = master ] || [ "$name" = volume ] || options+=(--env "WEED_JWT_FILER_SIGNING_KEY=$signing")
  fi
  options+=(--volume "$data/config/s3.json:/etc/seaweedfs/s3.json:ro")
  if has memlimit; then
    case "$name" in
      master | filer) options+=(--memory 1g) ;;
      volume) options+=(--memory "$volume_memory") ;;
      s3) options+=(--memory 2g --env GOMEMLIMIT=1228MiB) ;;
    esac
  fi
  if has sysctls && [ "$name" = s3 ]; then
    options+=(--sysctl "net.ipv4.tcp_rmem=4096 131072 1048576" --sysctl "net.ipv4.tcp_wmem=4096 16384 1048576")
  fi
  docker run "${options[@]}" "$SEAWEEDFS" "$@" >/dev/null
  echo "bench-sw-$name" >>"$data/containers"
}
: >"$data/containers"
master=(master "-ip=${at[master]}" -ip.bind=0.0.0.0 -mdir=/data/master -volumeSizeLimitMB=1024 -garbageThreshold=0.1)
volume=(volume "-mserver=${at[master]}:9333" "-ip=${at[volume]}" -ip.bind=0.0.0.0 -dir=/data/volume -max=0)
filer=(filer "-master=${at[master]}:9333" "-ip=${at[filer]}" -ip.bind=0.0.0.0 -defaultStoreDir=/data/filer)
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
    part s3 s3 "-filer=${at[filer]}:8888" -ip.bind=0.0.0.0 -port=8333 -config=/etc/seaweedfs/s3.json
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

gateway=${at[s3]}:8333
endpoint=http://$gateway
[ "$profile" = local ] || endpoint=http://127.0.0.1:28333
cat >"$data/store.env" <<EOF
S3_ENDPOINT=$endpoint
S3_BUCKET=snapshots
S3_REGION=us-east-1
AWS_ACCESS_KEY_ID=$key
AWS_SECRET_ACCESS_KEY=$secret
EOF

for _ in $(seq 120); do
  if curl --silent --output /dev/null "http://$gateway" && curl --silent --output /dev/null http://127.0.0.1:8474/version; then break; fi
  sleep 1
done
node "$here/shape.ts" --profile "$profile" --upstream "$gateway" --listen 0.0.0.0:28333
set -a
. "$data/store.env"
set +a
# Its S3 API takes a bucket a few seconds after it answers.
for attempt in $(seq 30); do
  node "$here/s3.ts" mkbucket && break
  [ "$attempt" -lt 30 ] || exit 1
  sleep 2
done
