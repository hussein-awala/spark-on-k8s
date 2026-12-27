#!/usr/bin/env bash
# Upgrade releases of the newest published chart to the source chart, then roll back.
# Run from the repository root after loading the chart-ci API image into the cluster.
set -euo pipefail
# Only run against the dedicated disposable CI cluster.
[[ "$(kubectl config current-context)" == kind-chart-upgrade-ci ]]

# The baseline and the API image of its appVersion, both pinned by digest. Move it to
# each newly published chart (docs/releases.md).
published_repository=https://hussein.awala.fr/spark-on-k8s-chart
published_chart=0.4.1
published_chart_sha256=d5006980e553e77760b3a9b95e1aa51f7cc2af4a42c46d9e0f96bb0231462d79
published_app=0.13.1
published_digest=sha256:08ce26fbf9a443c86668accee82016b0c5a9ad915a5db3a085fe45575518145f
repository=ghcr.io/hussein-awala/spark-on-k8s
source_chart=$(sed -n 's/^version: //p' chart/Chart.yaml)
account=console-spark-on-k8s
deployment=deployment/console-spark-on-k8s

fail() {
  echo "$*" >&2
  exit 1
}

expect_release() { # namespace revision chart-version
  local metadata
  metadata=$(helm get metadata console --namespace "$1")
  if ! grep -qx "REVISION: $2" <<<"$metadata" || ! grep -qx "VERSION: $3" <<<"$metadata" \
    || ! grep -qx "STATUS: deployed" <<<"$metadata"; then
    fail "Expected revision $2 of chart $3 deployed in $1, found:"$'\n'"$metadata"
  fi
}

expect_api() { # namespace image
  local container='{.spec.template.spec.containers[0]' user
  test "$(kubectl get "$deployment" --namespace "$1" -o jsonpath="$container.image}")" = "$2" \
    || fail "$1 does not run $2"
  test "$(kubectl get "$deployment" --namespace "$1" \
    -o jsonpath="$container.readinessProbe.httpGet.path}")" = /ready || fail "$1 does not probe /ready"
  user=$(kubectl get "$deployment" --namespace "$1" \
    -o jsonpath='{.spec.template.spec.securityContext.runAsUser}')
  test "$user" = 10001 || fail "$1 pods run as user '$user' instead of 10001"
  test "$(kubectl get "$deployment" --namespace "$1" \
    -o jsonpath='{.spec.template.metadata.labels.team}')" = analytics || fail "$1 lost its team label"
  kubectl rollout status "$deployment" --namespace "$1" --timeout 120s
  helm test console --namespace "$1" --timeout 120s
}

can() { # verb resource namespace release-namespace
  test "$(kubectl auth can-i "$1" "$2" --namespace "$3" \
    --as="system:serviceaccount:$4:$account")" = yes || fail "$4/$account cannot $1 $2 in $3"
}

uid() { # resource namespace
  kubectl get "$1" --namespace "$2" -o jsonpath='{.metadata.uid}'
}

same_uid() { # resource namespace expected-uid
  test "$(uid "$1" "$2")" = "$3" || fail "$2/$1 was replaced instead of updated in place"
}

absent() { # cluster-scoped resource
  test -z "$(kubectl get "$1" --ignore-not-found -o name)" || fail "$1 still exists"
}

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
helm pull spark-on-k8s --repo "$published_repository" --version "$published_chart" \
  --destination "$work"
published="$work/spark-on-k8s-$published_chart.tgz"
echo "$published_chart_sha256  $published" | sha256sum -c -

published_metadata=$(helm show chart "$published")
grep -Fqx "appVersion: $published_app" <<<"$published_metadata" || fail "Unexpected published API version"
kubectl create namespace analytics

# Keep an existing legacy-named grant in analytics and a namespace-qualified,
# read-only cluster grant. The published chart requires explicit opt-in to both scopes.
legacy=(--namespace upgrade-legacy -f tests/integration/chart/published-values.yaml
  --set namespaces=analytics --set readOnly=false --set rbac.legacyNames=true)
default=(--namespace upgrade-default -f tests/integration/chart/published-values.yaml
  --set-string 'namespaces=*')
install=(--set-string image.digest="$published_digest" --create-namespace --wait --timeout 300s)
helm install console "$published" "${legacy[@]}" "${install[@]}"
helm install console "$published" "${default[@]}" "${install[@]}"
suffix=$(printf '%s' "upgrade-default/$account" | sha256sum | cut -c1-8)
role_uid=$(uid role/"$account" analytics)
binding_uid=$(uid rolebinding/"$account"-edit analytics)
cluster_role_uid=$(uid clusterrole/"$account-$suffix" upgrade-default)
cluster_binding_uid=$(uid clusterrolebinding/"$account-$suffix" upgrade-default)

expect_access() {
  same_uid role/"$account" analytics "$role_uid"
  same_uid rolebinding/"$account"-edit analytics "$binding_uid"
  same_uid clusterrole/"$account-$suffix" upgrade-default "$cluster_role_uid"
  same_uid clusterrolebinding/"$account-$suffix" upgrade-default "$cluster_binding_uid"
  can create pods/exec analytics upgrade-legacy
  can get pods/exec analytics upgrade-legacy
  can list pods analytics upgrade-default
  test "$(kubectl auth can-i create pods/exec --namespace analytics \
    --as="system:serviceaccount:upgrade-default:$account")" = no || fail "Read-only release can exec"
  absent clusterrolebinding/"$account"-view
}

for namespace in upgrade-legacy upgrade-default; do
  expect_release "$namespace" 1 "$published_chart"
  expect_api "$namespace" "$repository@$published_digest"
done
expect_access

# A bad listener override must be rejected before Helm changes the release.
if output=$(helm upgrade console chart --namespace upgrade-default --reuse-values \
  --set-string 'env[0].name=SPARK_ON_K8S_API_PORT,env[0].value=65536' 2>&1); then
  fail "Invalid API listener port unexpectedly succeeded"
fi
grep -q "SPARK_ON_K8S_API_PORT must be between 1 and 65535" <<<"$output" || fail "Unexpected failure: $output"
expect_release upgrade-default 1 "$published_chart"

# Replay the original values for one release. For the other, retain its values
# but clear the published digest, which otherwise takes precedence over image.tag.
upgrade=(--set image.tag=chart-ci --set image.pullPolicy=Never --wait --timeout 180s)
helm upgrade console chart "${legacy[@]}" "${upgrade[@]}"
helm upgrade console chart --namespace upgrade-default --reset-then-reuse-values \
  --set-string image.digest= "${upgrade[@]}"
for namespace in upgrade-legacy upgrade-default; do
  expect_release "$namespace" 2 "$source_chart"
  expect_api "$namespace" "$repository:chart-ci"
done
expect_access

# Rollback must restore the immutable image while keeping both grants in place.
for namespace in upgrade-legacy upgrade-default; do
  helm rollback console 1 --namespace "$namespace" --wait --timeout 180s
  expect_release "$namespace" 3 "$published_chart"
  expect_api "$namespace" "$repository@$published_digest"
done
expect_access

for namespace in upgrade-legacy upgrade-default; do
  helm uninstall console --namespace "$namespace" --wait --timeout 120s
done
# The cluster-wide grant must not outlive its release.
absent clusterrolebinding/"$account-$suffix"
absent clusterrole/"$account-$suffix"
kubectl delete namespace upgrade-legacy upgrade-default analytics --wait --timeout 120s
