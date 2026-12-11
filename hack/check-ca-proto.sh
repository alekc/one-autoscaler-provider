#!/usr/bin/env bash
# Fails when proto/ or contracttest's cluster-autoscaler pin no longer match
# hack/cluster-autoscaler-version. README: "Upgrading cluster-autoscaler".
set -euo pipefail

root=$(cd "$(dirname "$0")/.." && pwd)
version=$(tr -d '[:space:]' < "$root/hack/cluster-autoscaler-version")
[[ $version =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]] || {
  echo "hack/cluster-autoscaler-version: not a version: '$version'" >&2; exit 1; }
tag="cluster-autoscaler-$version"
raw="https://raw.githubusercontent.com/kubernetes/autoscaler/$tag/cluster-autoscaler/cloudprovider/externalgrpc/protos"

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
fail=0
for f in externalgrpc.proto externalgrpc.pb.go externalgrpc_grpc.pb.go; do
  curl -fsSL --retry 3 --max-time 60 -o "$tmp/$f" "$raw/$f"
  if ! cmp -s "$tmp/$f" "$root/proto/$f"; then
    echo "proto/$f differs from $tag" >&2
    diff -u "$root/proto/$f" "$tmp/$f" | head -40 >&2 || true
    fail=1
  fi
done

# The tag is annotated: resolve it to its commit, which contracttest's
# pseudo-versions of the cluster-autoscaler modules must end in.
api="https://api.github.com/repos/kubernetes/autoscaler/git"
auth=()
[[ -n ${GITHUB_TOKEN:-} ]] && auth=(-H "Authorization: Bearer $GITHUB_TOKEN")
obj=$(curl -fsSL --retry 3 --max-time 60 ${auth[@]+"${auth[@]}"} "$api/ref/tags/$tag")
sha=$(jq -r .object.sha <<<"$obj")
if [[ $(jq -r .object.type <<<"$obj") == tag ]]; then
  sha=$(curl -fsSL --retry 3 --max-time 60 ${auth[@]+"${auth[@]}"} "$api/tags/$sha" | jq -r .object.sha)
fi
[[ $sha =~ ^[0-9a-f]{40}$ ]] || { echo "cannot resolve $tag to a commit" >&2; exit 1; }

# Effective version per module, as Go picks it: a replace for the required
# version, else a wildcard one. A local path or another module always fails.
mod=$(cd "$root/contracttest" && go mod edit -json)
for m in k8s.io/autoscaler/cluster-autoscaler k8s.io/autoscaler/cluster-autoscaler/apis; do
  v=$(jq -r --arg m "$m" '
    (first((.Require // [])[] | select(.Path == $m) | .Version) // null) as $req
    | ([(.Replace // [])[] | select(.Old.Path == $m and .Old.Version == $req)]
       + [(.Replace // [])[] | select(.Old.Path == $m and .Old.Version == null)]
       | first // null) as $rep
    | if $rep != null then
        if $rep.New.Path == $m and ($rep.New.Version // "") != "" then $rep.New.Version
        else "replaced by " + $rep.New.Path end
      else $req // "" end' <<<"$mod")
  if [[ -z $v ]]; then
    echo "contracttest/go.mod: no $m" >&2; fail=1; continue
  fi
  if ! [[ $v =~ ^v0\.0\.0-[0-9]{14}-${sha:0:12}$ ]]; then
    echo "contracttest/go.mod: $m at $v, not $tag (${sha:0:12})" >&2
    fail=1
  fi
done

[[ $fail -eq 0 ]] && echo "proto/ and contracttest match $tag (${sha:0:12})"
exit "$fail"
