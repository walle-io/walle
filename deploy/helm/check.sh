#!/usr/bin/env bash
# Checks the walle Helm chart: helm lint --strict on the oldest supported Helm (3.8) and the newest
# 4.x over every ci/*-values.yaml, the helm-unittest suites, kubeconform, helm-docs drift, and that
# the chart version and appVersion equal the workspace version. Every tool runs from an image pinned
# by version and digest (resolved with `docker buildx imagetools inspect`). Run from anywhere; needs
# Docker. `just helm-check` runs it, and so does the CI job `helm`. With the argument
# `docs` it only regenerates the values reference (`just helm-docs`).
set -euo pipefail
cd "$(dirname "$0")/../.."

# Pinned tool images. kubeconform is the same as in ci.yml; keep them in step.
HELM_FLOOR="alpine/helm:3.8.2@sha256:e26677bcdcf149efdb26840c2db1b9aeecd0e176f37606d23a94d78ce5b2ae17"
HELM_LATEST="alpine/helm:4.3.2@sha256:a3b9d617c0c30a6c488cebb429c4ba83995a26dc2184599af5fd408a361b2e67"
# The newest helm-unittest tag built on Helm 3 that runs on both amd64 and arm64 (3.20.2-1.1.0 lacks
# its arm64 binary).
HELM_UNITTEST="helmunittest/helm-unittest:3.21.0-1.0.3@sha256:6efb6b73ebaffeb7292998a1754077dc5e2a1bf77998aae2e019bc607836c9fd"
KUBECONFORM="ghcr.io/yannh/kubeconform:v0.8.0@sha256:faffaf43f95aa6425306e1ab8d6fcad72acb9049158f38e574c085ea1ec0f64e"
HELM_DOCS="jnorwood/helm-docs:v1.14.2@sha256:7e562b49ab6b1dbc50c3da8f2dd6ffa8a5c6bba327b1c6335cc15ce29267979c"

chart=deploy/helm/walle

# Runs a pinned image over the repository, mounted read-only.
run() {
  local image=$1
  shift
  docker run --rm -e HOME=/tmp -v "$PWD:/repo:ro" -w /repo "$image" "$@"
}

step() { printf '\n== %s\n' "$*"; }

# The values reference (H15): helm-docs renders README.md and the site page from `# --` comments in
# values.yaml, into a copy of the chart so the repository mount stays read-only. `docs` mode
# (`just helm-docs`) writes both files; the normal run fails when they differ from the committed ones.
docs_tmp=$(mktemp -d)
cache=""
trap 'rm -rf "$docs_tmp" "$cache"' EXIT
site_page=site/src/content/docs/deployment/helm-values.md
render_docs() {
  local out=$1
  cp -R "$chart" "$out/walle"
  docker run --rm --user "$(id -u):$(id -g)" -v "$out:/out" "$HELM_DOCS" \
    --chart-search-root /out --template-files README.md.gotmpl --output-file README.md
  docker run --rm --user "$(id -u):$(id -g)" -v "$out:/out" "$HELM_DOCS" \
    --chart-search-root /out --template-files site.md.gotmpl --output-file helm-values.md
}

if [ "${1:-}" = docs ]; then
  step "helm-docs: write the values reference"
  render_docs "$docs_tmp"
  cp "$docs_tmp/walle/README.md" "$chart/README.md"
  cp "$docs_tmp/walle/helm-values.md" "$site_page"
  exit 0
fi

for helm in "$HELM_FLOOR" "$HELM_LATEST"; do
  for values in "$chart"/ci/*-values.yaml; do
    step "helm lint --strict ($helm, $values)"
    run "$helm" lint --strict "$chart" -f "$values"
  done
done

step "helm unittest"
# helm-unittest creates tests/__snapshot__ even without snapshot tests, so the chart is mounted
# writable here, as the calling user; the empty directory is removed afterwards.
status=0
docker run --rm -e HOME=/tmp --user "$(id -u):$(id -g)" -v "$PWD/$chart:/chart" "$HELM_UNITTEST" /chart || status=$?
rmdir "$chart/tests/__snapshot__" 2>/dev/null || true
[ "$status" -eq 0 ] || exit "$status"

# kubeconform over `helm template` of every ci/*-values.yaml, on both Helm versions and two
# Kubernetes versions: the chart's floor (1.28) and the newest schemas kubeconform's default
# location has (recheck when a newer Kubernetes minor ships). `helm template` defaults to the
# Kubernetes of its own Helm release, so --kube-version is always passed. The CRDs the chart can
# render (PodMonitor, ServiceMonitor, HTTPRoute) are checked against the datreeio CRDs-catalog
# at a pinned commit.
CRDS_CATALOG=a156431e79b70bc42c4a280a90abc1d5f1045e69
KUBE_VERSIONS="1.28.0 1.37.0"
crds="https://raw.githubusercontent.com/datreeio/CRDs-catalog/$CRDS_CATALOG/{{.Group}}/{{.ResourceKind}}_{{.ResourceAPIVersion}}.json"
cache=$(mktemp -d)
for helm in "$HELM_FLOOR" "$HELM_LATEST"; do
  for kube in $KUBE_VERSIONS; do
    for values in "$chart"/ci/*-values.yaml; do
      step "kubeconform (${helm%%@*}, Kubernetes $kube, $values)"
      run "$helm" template walle "$chart" -f "$values" --kube-version "$kube" |
        docker run --rm -i --user "$(id -u):$(id -g)" -v "$cache:/cache" "$KUBECONFORM" \
          -strict -summary -cache /cache -kubernetes-version "$kube" \
          -schema-location default -schema-location "$crds" \
          -ignore-missing-schemas=false -
    done
  done
done

step "helm-docs: values reference is up to date"
render_docs "$docs_tmp"
if ! diff -u "$chart/README.md" "$docs_tmp/walle/README.md" ||
  ! diff -u "$site_page" "$docs_tmp/walle/helm-values.md"; then
  echo "::error::the values reference is out of date; run just helm-docs"
  exit 1
fi
echo "values reference: ok"

step "chart version"
# The version of [workspace.package] in the root Cargo.toml, read without cargo so the job needs no
# Rust toolchain.
workspace=$(awk '/^\[/ { in_table = ($0 == "[workspace.package]") } in_table && /^version *=/ { gsub(/^version *= *"|" *(#.*)?$/, ""); print; exit }' Cargo.toml)
if [ -z "$workspace" ]; then
  echo "::error::no version found in [workspace.package] of Cargo.toml"
  exit 1
fi
chart_version=$(sed -n 's/^version: *//p' "$chart/Chart.yaml" | tr -d '"')
app_version=$(sed -n 's/^appVersion: *//p' "$chart/Chart.yaml" | tr -d '"')
if [ "$chart_version" != "$workspace" ] || [ "$app_version" != "$workspace" ]; then
  echo "::error::Chart.yaml version ($chart_version) and appVersion ($app_version) must equal the workspace version ($workspace)"
  exit 1
fi
echo "version $chart_version, appVersion $app_version, workspace $workspace: ok"
