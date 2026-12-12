# one-autoscaler-provider chart

Deploys the OpenNebula `externalgrpc` provider for cluster-autoscaler: one
Deployment (a single replica, `Recreate`), a ServiceAccount, a Service with the
gRPC (`8086`) and metrics (`8080`) ports, and optionally a CiliumNetworkPolicy
and the cloud-config Secret cluster-autoscaler reads. It ships no RBAC: Node
GC needs a ClusterRole with `nodes` `get`, `list`, `delete` bound to the
ServiceAccount, and CSR approval the ClusterRoles below, which you create
yourself (see the project README).

## Install

```sh
helm install one-autoscaler-provider \
  oci://ghcr.io/alekc/charts/one-autoscaler-provider --version 0.3.0 \
  -n one-autoscaler -f my-values.yaml
```

## Values

The schema (`values.schema.json`) rejects unknown keys and a missing required
value at `helm template` / `install` time.

| Key | Default | Meaning |
| --- | --- | --- |
| `image.repository` | `ghcr.io/alekc/one-autoscaler-provider` | image |
| `image.tag` | chart `appVersion` | image tag |
| `image.digest` | `""` | `sha256:...`; used instead of the tag when set |
| `existingSecrets.one` | required | Secret with keys `endpoint` (XML-RPC URL, passed as `ONE_AUTOSCALER_XMLRPC_ENDPOINT`) and `auth` (`user:password`, mounted as the `--auth-file`) |
| `existingSecrets.worker` | required | Secret with key `worker.yaml`, mounted as the `--worker-config-file` |
| `args` | required keys below | provider flags without dashes, rendered as `--key=value`; `node-gc`, `csr-approve`, `csr-approve-client` and `release` are booleans; `csr-approve-client` needs `bootstrapToken.ttl` and `bootstrapToken.groups` without `system:bootstrappers:nodes` |
| `args.vcpu` | `0` | guest vCPUs per VM; omit or set to `0` to use `args.cpu` |
| `workerConfigDelivery` | `user-data` | `user-data` or `talos-api`: how a new VM gets its worker config (see below); rendered as `--worker-config-delivery`, which the schema refuses in `args` |
| `allowUnauthenticatedGRPC` | `false` | allow plain gRPC with no NetworkPolicy (see below) |
| `ports.grpc`, `ports.metrics` | `8086`, `8080` | container and Service ports |
| `service.type` | `ClusterIP` | the only type the schema accepts |
| `serviceAccount.create`, `.name`, `.annotations` | `true`, fullname, `{}` | the ServiceAccount; its token is mounted only when `args.node-gc`, `args.csr-approve` or `args.csr-approve-client` is true, `bootstrapToken.ttl` is set or `workerConfigDelivery` is `talos-api` |
| `bootstrapToken.ttl` | `""` | lifetime (whole minutes, `1m` to `55m`, so clock skew stays under a one-hour admission cap) of a per-VM bootstrap token; with `talos-api` it must also be at least 2 x (2 x `call-timeout` + 10s), 140s at the default, or the provider refuses to start; empty leaves the feature off and the flag unset (see below) |
| `bootstrapToken.groups` | `""` | `auth-extra-groups` of those tokens, comma separated; empty keeps the provider default `system:bootstrappers:nodes` |
| `deploymentAnnotations` | `{}` | annotations of the Deployment (`podAnnotations` is for the pods) |
| `resources` | small requests, 256Mi limit | container resources |
| `nodeSelector`, `tolerations`, `affinity`, `priorityClassName` | empty | scheduling |
| `podSecurityContext`, `securityContext` | restricted PSS | security contexts |
| `extraVolumes`, `extraVolumeMounts` | `[]` | for example the mTLS files for `args.tls-*` |
| `networkPolicy.enabled` | `false` | render a CiliumNetworkPolicy |
| `networkPolicy.grpcFrom` | upstream chart labels for release `cluster-autoscaler` with `cloudProvider: externalgrpc` | pods allowed to reach gRPC |
| `networkPolicy.metricsFrom` | `{}` | pods allowed to scrape metrics; empty adds no rule |
| `networkPolicy.allowHostProbes` | `true` | let the kubelet reach the probes |
| `networkPolicy.dnsSelectors` | `k8s-app` `kube-dns` and `node-local-dns` in `kube-system` | DNS pods; may be empty when `dns.toHost` is true |
| `networkPolicy.dns.toHost` | `false` | also allow DNS to the `host` entity, for a node-local resolver on the host network |
| `networkPolicy.dns.ports` | `["53"]` | DNS ports, allowed over UDP and TCP |
| `networkPolicy.xmlrpc` | `[]`, at least one when enabled | `{cidr, port}` of the OpenNebula endpoint |
| `networkPolicy.talosAPI` | `[]`, at least one when `talos-api` and enabled | `{cidr, port}` of the pool VMs' Talos API (port `50000`); also adds egress to the `remote-node` entity on those ports |
| `clusterAutoscaler.cloudConfig.create` | `false` | render the cloud-config Secret |
| `clusterAutoscaler.cloudConfig.name` | `cluster-autoscaler-cloud-config` | its name; key `cloud-config` |
| `clusterAutoscaler.cloudConfig.grpcTimeout` | `5s` | `grpc_timeout` in it |
| `clusterAutoscaler.cloudConfig.tls.cert`, `.key`, `.cacert` | empty | client certificate, key and server CA as paths inside the cluster-autoscaler pod; rendered as `cert`, `key`, `cacert` |

The gRPC port can create and delete VMs, so rendering fails unless it is
protected: set `networkPolicy.enabled`, or the `args.tls-cert`, `tls-key` and
`tls-client-ca` mTLS args, or opt out with `allowUnauthenticatedGRPC: true`.

With the `tls-*` args and `clusterAutoscaler.cloudConfig.create`, the three
`cloudConfig.tls` paths are required, and they are refused without the `tls-*`
args (a TLS client against a plain server). They must be set all together.
`cloudConfig.tls` is ignored when `create` is false. Mount the files into the cluster-autoscaler pod yourself; both sides read them
at start, so a renewal needs a restart. `chart/ci-values-mtls.yaml` shows the
mTLS values.

Endpoint selectors without a `k8s:io.kubernetes.pod.namespace` label match
pods in the release namespace only. With `args.node-gc`, `args.csr-approve`
or `args.csr-approve-client` true or `bootstrapToken.ttl` set the policy also
allows egress to the
`kube-apiserver` entity. The default DNS selectors cover
CoreDNS and a pod-networked NodeLocal DNSCache (Cilium LocalRedirectPolicy).

With `bootstrapToken.ttl` set the provider creates one bootstrap token Secret
per VM in `kube-system` and writes it to `cluster.token` of that VM's config;
the worker config Secret then needs no token. The chart ships no RBAC, so
bind a Role in `kube-system` granting `create` on `secrets` to the provider's
ServiceAccount (the README at the repository root has the manifest). That
right is broad: a ValidatingAdmissionPolicy limiting the account to well
formed token Secrets and denying UPDATE and DELETE is strongly recommended,
and the rules are listed in the root README under "Bootstrap tokens". A live
token in a group bound to node-client CSR auto-approval lets its holder obtain
a node client certificate for any node name, so keep the TTL short. The
policy also allows egress to the `kube-apiserver` entity in that case. Set the
flags through `bootstrapToken`, not `args`: the schema refuses
`bootstrap-token-ttl` and `bootstrap-token-groups` there.

With `args.csr-approve: true` the provider approves the kubelet serving
certificate requests of pool Nodes (see "Kubelet serving CSRs" in the root
README). Bind this ClusterRole to the provider's ServiceAccount:

```yaml
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRole
metadata:
  name: one-autoscaler-provider-csr-approve
rules:
  - apiGroups: [certificates.k8s.io]
    resources: [certificatesigningrequests]
    verbs: [get, list, watch]
  - apiGroups: [certificates.k8s.io]
    resources: [certificatesigningrequests/approval]
    verbs: [update]
  - apiGroups: [certificates.k8s.io]
    resources: [signers]
    resourceNames: [kubernetes.io/kubelet-serving]
    verbs: [approve]
```

A cluster-wide approver for the same signer must not approve pool usernames
(`system:node:<name-prefix>*`), or it approves what this one leaves Pending.
A ValidatingAdmissionPolicy on `certificatesigningrequests/approval` that
lets only the provider's ServiceAccount approve those usernames, and the
provider nothing else but, with `args.csr-approve-client`, the pool client
requests below, enforces the split. `chart/ci-values-csr.yaml` shows the
values.

With `args.csr-approve-client: true` the provider approves the node client
certificate requests made with the bootstrap tokens it minted, each only for
the node name of the token's VM (see "Client CSR approval" in the root
README). It needs `bootstrapToken.ttl`, and `bootstrapToken.groups` set to a
group no node-client auto-approval binding covers, such as
`system:bootstrappers:one-autoscaler`; the render fails without the TTL, with
the groups empty, or with `system:bootstrappers:nodes` among them. Bind the
same rules with the signer `kubernetes.io/kube-apiserver-client-kubelet` (one
ClusterRole can list both signers):

```yaml
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRole
metadata:
  name: one-autoscaler-provider-csr-approve-client
rules:
  - apiGroups: [certificates.k8s.io]
    resources: [certificatesigningrequests]
    verbs: [get, list, watch]
  - apiGroups: [certificates.k8s.io]
    resources: [certificatesigningrequests/approval]
    verbs: [update]
  - apiGroups: [certificates.k8s.io]
    resources: [signers]
    resourceNames: [kubernetes.io/kube-apiserver-client-kubelet]
    verbs: [approve]
```

CEL cannot read the node name inside the request, but a
ValidatingAdmissionPolicy on UPDATE of
`certificatesigningrequests/approval` can check the rest:

- the provider's ServiceAccount may add an Approved condition to a
  `kubernetes.io/kube-apiserver-client-kubelet` request only when
  `spec.username` starts with `system:bootstrap:` and `spec.groups` contains
  the pool group (and, with `args.csr-approve`, to the serving requests
  above), and to nothing else;
- every other user, kube-controller-manager included, may not add an
  Approved condition to a request whose `spec.groups` contains the pool
  group.

The policy does not stop a stolen provider credential, which can mint a
pool token and approve any node name with it; keep the RBAC grant short.

Roll out the cluster side first: the RBAC, the approval policy, a binding
of the `system:node-bootstrapper` ClusterRole to the pool group (so the
kubelet can create its CSR), and the token Secret policy accepting the new
`auth-extra-groups` value (both values during the switch, or switched in
the same step with no scale-up in flight). Then change
`bootstrapToken.groups` and turn on `args.csr-approve-client` in the same
upgrade. Roll back in reverse (the token Secret policy accepts both values
again before the provider goes back), with no scale-up in flight: a VM mid-join
holds a pool-group token that nothing approves once the flag is off, and
cluster-autoscaler removes it after `--max-node-provision-time` (at the group's
minimum size only with `--force-delete-unregistered-nodes`; otherwise delete it by hand).
`chart/ci-values-bootstrap.yaml` shows the values.

With `workerConfigDelivery: talos-api` the provider pushes the worker config
to each new VM's Talos API on port 50000 instead of writing it to `USER_DATA`
(see "Worker config delivery" in the root README). It then needs the
Kubernetes API whatever else is on: the token is mounted, the policy allows
egress to `kube-apiserver`, and you bind a ClusterRole with `nodes` `list` to
the ServiceAccount (the provider exits at startup without it); an external
binding must grant `nodes` `list`. The port in `networkPolicy.talosAPI` must
be `50000`. Only IPv4 addresses are used. With
`networkPolicy.enabled` the render fails unless `networkPolicy.talosAPI` lists
the CIDRs that cover the pool VMs, as `toCIDR` egress on their port. The same
ports are also allowed to the `remote-node` entity, because an address reused
before its old Node is collected is seen by Cilium as a node and not as a
CIDR. `chart/ci-values-talosapi.yaml` shows the values, with documentation
range addresses. Switch modes only with the pool at 0 and no VM on HOLD.

The Secret volumes use `defaultMode: 288`, which is `0440` in decimal.

`args` must hold `node-group-id`, `pool-label`, `pool`, `name-prefix`,
`max-size`, `cpu`, `memory-mb`, `disk-image-id`, `system-ds-id` and `vnet-id`;
`listen`, `metrics-listen`, `xmlrpc-endpoint`, `auth-file` and
`worker-config-file` are set by the chart and refused here. Example:

```yaml
args:
  node-group-id: pool-a
  pool-label: example.com/pool
  pool: pool-a
  name-prefix: pool-a-
  max-size: 3
  cpu: 4
  memory-mb: 16384
  disk-image-id: 11
  system-ds-id: 21
  vnet-id: 31
  node-gc: true
```

`chart/ci-values.yaml` is a complete example used by CI.
