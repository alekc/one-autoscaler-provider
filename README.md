# one-autoscaler-provider

A gRPC server that implements the Kubernetes cluster-autoscaler `externalgrpc`
cloud provider on top of OpenNebula. It manages one node group of Talos worker
VMs: cluster-autoscaler asks for N more nodes, this service creates VMs in
OpenNebula, and deletes them again on scale-down.

The wire protocol is the one shipped with the cluster-autoscaler release in
`hack/cluster-autoscaler-version` (`proto/`, copied unchanged; see
[Upgrading cluster-autoscaler](#upgrading-cluster-autoscaler)). The server does
not import the cluster-autoscaler module.

## How a VM is created

`NodeGroupIncreaseSize` validates the request against the maximum, records it
and returns at once (cluster-autoscaler's `grpc_timeout` defaults to 5s). The
whole delta is accepted or none of it. A background worker then, per VM:

1. allocates the VM on HOLD from a generated template (name `<prefix><random>`),
2. with `--bootstrap-token-ttl` set, mints a bootstrap token for it (see
   Bootstrap tokens),
3. merges a CONTEXT carrying the per-VM Talos config (`USER_DATA`) into it,
4. releases it.

The Talos worker config given with `--worker-config-file` is patched so that
`machine.kubelet.extraArgs.provider-id` is `one://<vmid>` in the v1alpha1
document only. The kubelet therefore registers its Node with the provider id
cluster-autoscaler expects, and nothing needs to patch Nodes afterwards. The
config is checked at startup (it must hold exactly one v1alpha1 document the
patcher can handle) and read once. Without per-VM tokens it must carry a
non-empty `cluster.token`, shared by every VM: to rotate it, change the file
and restart the process.

With `--worker-config-delivery=talos-api` steps 2 and 3 do not happen at
allocation: the VM gets a CONTEXT with `NETWORK` and `SET_HOSTNAME` only, and
the config is pushed later (see Worker config delivery).

With `--release=false` step 4 is skipped: the VM stays on HOLD with its
CONTEXT written, so it can be inspected before anything boots. It still
counts as a `creating` instance, so after `--placement-timeout` it is
reported with error info and cluster-autoscaler deletes it.

If any step after the allocation fails the VM is terminated with
`terminate-hard`, and if the allocation itself fails there is no VM at all. In
both cases the request does not disappear: it stays in the target size as a
failed provision (see below), so cluster-autoscaler sees the error and backs
the group off instead of asking again on every loop.

## Worker config delivery

`--worker-config-delivery` picks how a new VM gets its Talos worker config.

- `user-data` (the default, as in 0.4.0 and before): the config goes into the
  VM's `USER_DATA`, written while the VM is on HOLD.
- `talos-api` (recommended): the VM is created with no `USER_DATA` key. Once it
  is running, the provider sends the config to its Talos maintenance API on
  port 50000, the way `talosctl apply-config --insecure` does.

Why not `USER_DATA`: OpenNebula keeps the CONTEXT of a VM after it is DONE, and
the accounting history keeps the copy made at deploy time. Neither can be
cleared by the provider, so every worker config written there, bootstrap token
and cluster secret included, stays in OpenNebula for good. With `talos-api` a
new VM never carries the config in OpenNebula. Records of VMs created in
`user-data` mode are not changed by switching; only rotating the secrets in the
config closes that.

How a push works. A pusher runs every 10 seconds, separate from the worker,
and holds no lock while it probes or pushes. Each tick lists the Nodes once.
If that list fails, the rest of the tick is skipped: nothing is pushed or
terminated. Then, oldest VM first and one at a time, for each member VM that
is ACTIVE and RUNNING and has no Node with provider id `one://<id>`, it:

1. re-reads the VM from OpenNebula (still running, not sent `terminate-hard`)
   and uses that fresh first IPv4 address; only IPv4 is supported;
2. opens a TLS connection to `<ip>:50000` without checking the server
   certificate, as `talosctl --insecure` does, and classifies the answer:
   refused, timeout or reset is `not_ready` and is retried on the next tick; a
   TLS "certificate required" alert means the node already has a config
   (`configured`) and is never pushed to again; a completed handshake with
   ALPN `h2` and no alert in the read window is taken as maintenance mode (a
   heuristic, not proof); anything else is `error` and is retried;
3. only when the node answers in maintenance mode, mints the VM's bootstrap
   token if `--bootstrap-token-ttl` is set (once per VM, again when less than
   the larger of min(5 minutes, half the TTL) and two call timeouts plus the
   apply timeout is left, so it outlives the checks), patches the
   worker config (`provider-id`, `cluster.token`), lists the Nodes again,
   reads the VM once more (running, same address, not being deleted) and
   calls `ApplyConfiguration` in mode `AUTO` with a 10 second timeout. The
   probe connection is not reused: it is a raw TLS read that has used up
   its window, the Talos client does its own handshake, and the probe
   authenticates nothing anyway. The checks narrow the window between probe
   and apply; they do not close it, and a delete after them reaches only a
   VM going away.

A reply lost after the node accepted the config is resolved by the next
probe when the node has switched to mTLS and answers `configured`; then the
config is not sent twice. A node that took the config and still answers in
maintenance mode is sent it again; only the fake backs that, the live
behaviour is unverified, and the push timeout bounds the outcome. A
restarted provider probes every running VM
without a Node the same way, so it pushes only to VMs still in maintenance
mode, and no second VM is created for one whose push was interrupted. The
Allocate-to-Release window keeps its 0.4.0 behaviour (see Availability).
`probe-talos <ip>` runs the probe alone, read only, and prints the class. It
works in the distroless image through
`kubectl exec <pod> -- /one-autoscaler-provider probe-talos <ip>`.

The push timeout, `--config-push-timeout` (default `5m`), counts from the
OpenNebula history start time (RSTIME) of the VM, so a restart does not reset
it; a VM with no recorded start uses its creation time, and a running VM with
no IPv4 address counts as pending, with one warning, and times out too. A VM
that has no Node and got no config by then is terminated with
`terminate-hard` and replaced in the target by a failed provision
(`one-config-push-failed`), so cluster-autoscaler retries instead of waiting
out `--provision-error-window`. That placeholder counts toward the target and
can trigger cluster-autoscaler backoff for the group. A VM that got its config
(pushed, or found already configured) and still has no Node is terminated the
same way once 3 more minutes have passed. This is an autonomous
`terminate-hard` path. It only acts on a VM created less than
`--provision-error-window` ago (the creation time, not the start): an older
VM without a Node, for example after a restart or a migration, gets one
warning, is not probed again and is not counted as pending, but is still
watched for its Node. The decision rests on reads of the VM and the Nodes
taken just before the lock, with none under it. It takes the lock shared with
delete requests. If that wait exceeds one second
the verdict is dropped and decided again on the next tick; otherwise it
rechecks membership, delete marks, the busy count and the age in memory and
terminates. A VM this process already terminated, still listed and still
RUNNING with no Node after the delete mark expires is terminated again,
whatever its age, with no second placeholder. While its placeholder is
listed the VM is not counted in the target or the pending gauge; once the
placeholder is gone (deleted by cluster-autoscaler or expired) the VM counts
again, including one that joined late or left RUNNING.
The log line is INFO, `worker config push timed out, vm
terminated`, with the VM id and name. Startup refuses a configuration where
`--placement-timeout` + `--config-push-timeout` + 3 minutes (the allowance for
the node to join) exceeds `--provision-error-window`.

Things to know:

- The provider needs the Kubernetes API in this mode: `nodes` `list`. It exits
  at startup naming that RBAC if the first Node list fails. A failed Node
  list at the start of a tick stops the whole tick; a failed list in the
  recheck before an apply or a terminate skips only that VM for the tick.
- The push is encrypted but unauthenticated, because a new node's certificate
  is not known in advance. A host that answers on the VM's address during the
  push window receives the worker config: with `--bootstrap-token-ttl=0`
  that carries the shared `cluster.token` of the worker config, with a TTL
  the fresh per-VM token. Anyone reaching port 50000 first can configure the
  VM (it then never joins and is terminated 3 minutes after the push
  timeout). A security group or
  firewall on port 50000 limits who can configure a node but does not
  authenticate the host; the provider does not close this.
- Error text from the node's apid and from the Secret create is not logged
  or wrapped: only the gRPC code, or a fixed category for known failure
  reasons. A failed Node list is logged as client-go returned it.
- A Node list through an external RBAC binding must grant `nodes` `list`.
- The "an allocation is in progress" check is global and sampled: it is read
  at the start of a tick and again under the lock before a terminate, so a
  job that starts in between can overlap a push.
- Port 50000 of the pool VMs is needed from the provider pod only before the
  node joins; once configured, a node demands a client certificate the
  provider does not have.
- Switching mode with VMs present: scale the pool to 0 with no VM on HOLD
  first. Going back to `user-data` writes secrets into OpenNebula again.
- Metrics: `one_autoscaler_config_pushes_total{result}` with `ok`,
  `not_ready`, `configured`, `error` and `timeout`, and the gauge
  `one_autoscaler_config_push_pending`. Neither the config nor the token is
  logged; `worker config pushed` carries the id, name and address.

## Failed provisions

A failed provision is listed by `NodeGroupNodes` as an instance with the id
`one://failed-<n>` (`n` counts up from a clock-based seed, so ids are not
reused after a restart), state
`creating` and error info: class 1 (out of resources) when the OpenNebula
allocation failed, class 99 when a later step failed (`one-config-push-failed`
when the config push timed out). It counts in the target
size. cluster-autoscaler deletes instances with error info through
`NodeGroupDeleteNodes`, which drops the failed provision without calling
OpenNebula. If nobody removes it, it expires after 30 minutes
(`one_autoscaler_failed_provisions_expired_total`). A restart forgets failed
provisions. `one_autoscaler_failed_provisions` counts the current ones.

If the terminate after a failed step fails too, the VM stays a member and is
counted as such. It is reported with error info once it has been PENDING or on
HOLD for `--placement-timeout`, while it is younger than
`--provision-error-window`, and cluster-autoscaler deletes it then. An older one
is `creating` without error info and is removed later through
cluster-autoscaler's unregistered-node cleanup.

## Membership and safety rules

- A VM is a member only if the connected OpenNebula user owns it and its name
  starts with `--name-prefix`. Nothing else is ever deleted. That rule also
  adopts a VM of that user that someone created by hand with a matching name,
  and it cannot tell two groups apart that share a user and overlap in prefix
  (`pool-` and `pool-a-`). Run one node group per OpenNebula user and name
  prefix, with prefixes that do not start with one another.
- `NodeGroupForNode` answers only for provider ids `one://<vmid>` of current
  members and for failed provisions. Every other Node (including the existing
  tofu-managed ones with an empty provider id) gets an empty group id, which
  means "not managed".
- `NodeGroupDeleteNodes` resolves the VM by provider id only (cluster-autoscaler
  sends fake nodes whose name and provider id are both the instance id; a name
  is never trusted). It reads each VM from OpenNebula and refuses a VM that is
  not owned by the user or lacks the prefix, with an error and before touching
  anything. A VM that is already gone or already terminating counts as deleted,
  duplicates in one call are collapsed, and repeating a call for a node that was
  already deleted succeeds without another `terminate-hard`. A VM that is still
  listed 10 minutes after `terminate-hard` is treated as live again, so the
  next call retries it.
- `NodeGroupDecreaseTargetSize` cancels requests the worker has not picked up,
  then failed provisions, in that order. It refuses to go beyond them, because
  that would delete a VM. cluster-autoscaler calls it when the target stays above
  the number of registered nodes. A refusal on its scale-up timeout path is only
  logged, but on its node-group-size fix path it aborts that autoscaler loop,
  which is why failed provisions are cancellable.
- `Refresh` re-lists the VMs within `--refresh-rpc-timeout` (default 3s, always
  under cluster-autoscaler's 5s `grpc_timeout`). On a timeout or error it serves
  the last good listing until `--refresh-staleness` has passed; then it returns
  an error (which aborts that autoscaler loop). Listings never run at once.
- Target size is the live member VMs plus accepted requests not yet allocated,
  requests being allocated, and failed provisions.
- Instance states: HOLD, PENDING, PROLOG and BOOT are `creating`; RUNNING is
  `running`; VMs being terminated (EPILOG, SHUTDOWN, CLEANUP, DONE) are
  `deleting`. SHUTDOWN_POWEROFF is not `deleting`.
- Error info makes cluster-autoscaler delete the instance, so it is given only
  to a VM that never became a node: PENDING or HOLD longer than
  `--placement-timeout` (class 1 for PENDING, 99 for HOLD), or an LCM `*_FAILURE`
  state or CLONING_FAILURE, in both cases only while the VM is younger than
  `--provision-error-window` (class 99 for the failures). An older VM back in
  PENDING (recreated or resumed) is `creating` without error info.
  A member in UNKNOWN or BOOT_UNKNOWN is `running` without error info at any
  age, and so is a member in a failure state older than the window: it may be a
  working node that lost its host, and deleting it is an operator decision.
  `one_autoscaler_failed_vms` counts members in a failure state.
- Orphans are only reported, never deleted: `one_autoscaler_foreign_vms` (VMs of
  the user without the prefix) and `one_autoscaler_orphan_leases` (used leases of
  the reservation minus member VMs). The lease gauge is a heuristic: leases held
  by anything else on the network count as orphans. It is refreshed by the
  periodic sync only, and a failed lookup keeps the previous value
  (`one_autoscaler_lease_errors_total`).

## Flags

Every flag also reads `ONE_AUTOSCALER_<FLAG>` (upper case, dashes to
underscores); a flag wins over the environment. Identity values have no
defaults and the process exits non-zero with every problem listed when one is
missing.

| Flag | Default | Meaning |
| --- | --- | --- |
| `--listen` | `:8086` | gRPC address |
| `--metrics-listen` | `:8080` | `/metrics` and `/healthz` |
| `--xmlrpc-endpoint` | required | OpenNebula XML-RPC URL |
| `--auth-file` | required | file holding `user:password` (never logged) |
| `--node-group-id` | required | node group id |
| `--min-size`, `--max-size` | `0`, required | group bounds |
| `--pool-label` | required | key of the pool label and taint, a qualified label key such as `example.com/pool`; keys in the `kubernetes.io` and `k8s.io` namespaces (subdomains included) are refused, and `--node-labels` must not set it |
| `--pool` | required | value of the pool label and taint |
| `--pool-taint-effect` | `NoSchedule` | effect of the pool taint on the template node: `NoSchedule` or `PreferNoSchedule`; must match the taint the Talos worker config registers |
| `--name-prefix` | required | VM name prefix, the membership rule |
| `--cpu`, `--memory-mb` | required | OpenNebula CPU reservation (a whole number) and memory of each VM |
| `--vcpu` | `0` | guest vCPUs per VM; `0` uses `--cpu` |
| `--disk-image-id` | required | image of the system disk |
| `--disk-size-mb` | `0` | disk size (0 keeps the image size) |
| `--system-ds-id` | required | system datastore (`SCHED_DS_REQUIREMENTS`) |
| `--vnet-id` | required | reservation virtual network of the NIC |
| `--vm-group-id`, `--vm-group-role` | none | optional VM group, set together |
| `--worker-config-file` | required | Talos worker machine config (read once) |
| `--worker-config-delivery` | `user-data` | how a new VM gets its worker config: `user-data` or `talos-api` (see Worker config delivery) |
| `--config-push-timeout` | `5m` | `talos-api`: time after a VM starts before one without its config is terminated; with `--placement-timeout` and 3 minutes it must fit in `--provision-error-window` |
| `--release` | `true` | release each new VM from HOLD after its CONTEXT update; `false` leaves it on HOLD (see below) |
| `--placement-timeout` | `5m` | PENDING or HOLD time before a VM is reported failed |
| `--provision-error-window` | `15m` | age up to which a failure state, or PENDING/HOLD past the placement timeout, counts as a failed provision; keep it equal to cluster-autoscaler's `--max-node-provision-time` and above `--placement-timeout` |
| `--refresh-staleness` | `2m` | tolerated age of the last good listing |
| `--refresh-rpc-timeout` | `3s` | listing budget inside the Refresh RPC; must be under 5s |
| `--call-timeout` | `30s` | timeout of one OpenNebula call |
| `--node-cpu`, `--node-memory`, `--node-pods` | `4`, `16Gi`, `110` | template node allocatable |
| `--node-labels` | none | extra template node labels, `k=v,k=v` |
| `--tls-cert`, `--tls-key`, `--tls-client-ca` | none | mTLS; all three or none |
| `--node-gc` | `false` | delete pool Nodes whose VM is gone (see Node GC) |
| `--node-gc-notready` | `10m` | how long a Node's Ready condition must be non-True before Node GC may delete it |
| `--csr-approve` | `false` | approve kubelet serving CSRs of pool Nodes whose IP SANs are their VM's NIC addresses (see Kubelet serving CSRs) |
| `--csr-approve-client` | `false` | approve node client CSRs made with a bootstrap token this process minted, only for that token's VM name; needs `--bootstrap-token-ttl` and `--bootstrap-token-groups` without `system:bootstrappers:nodes` (see Client CSR approval) |
| `--bootstrap-token-ttl` | `0` | lifetime of a per-VM bootstrap token, from `1m` to `55m` (headroom for clock skew under an admission policy capping expiry at one hour); with `talos-api` the floor is also 2 x (2 x `--call-timeout` + 10s), 140s at the default; `0` turns minting off (see Bootstrap tokens) |
| `--bootstrap-token-groups` | `system:bootstrappers:nodes` | `auth-extra-groups` of each token, comma separated; every item must match `^system:bootstrappers:[a-z0-9:-]{0,255}[a-z0-9]$` |

With mTLS configured the server requires and verifies client certificates. The
server certificate must carry a SAN that matches the address cluster-autoscaler
dials (`address:` in its cloud config), or the client rejects the handshake.

`--node-cpu`, `--node-memory` and `--node-pods` describe the node
cluster-autoscaler simulates a scale-up with, and they are reported as both
capacity and allocatable. A real node offers less than the VM has: the kubelet
and the system reserve some. Set them to the allocatable values observed on a
running node of this pool (`kubectl get node -o jsonpath='{.status.allocatable}'`),
not to the VM size, or cluster-autoscaler will add nodes that cannot hold the pods
it counted on. The template carries the pool label, the pool taint with
`--pool-taint-effect` and the labels from `--node-labels`; keep those equal to
what the Talos worker config registers. With `NoSchedule` cluster-autoscaler
scales up only for pods that tolerate the taint. With `PreferNoSchedule` any
pending pod that otherwise fits the template can scale the pool up, and the
scheduler still prefers Nodes without the taint while they have room.
cluster-autoscaler uses this template whenever it has no suitable real Node of
the group to copy (none, or only cordoned or just started ones) and none
cached, not only at zero; otherwise it copies a real Node with the taint the
worker config registered.

`/healthz` on the metrics port is liveness only: it answers while the process
runs, whether or not OpenNebula is reachable. Alert on
`one_autoscaler_last_refresh_timestamp_seconds` for that.

## Node GC

Without a cloud-controller-manager nothing removes the Node object of a VM
that was terminated, so it stays `NotReady` forever. With `--node-gc` the
server deletes such Nodes itself, every 30 seconds, using the in-cluster
service account. It is off by default, and the process fails at startup when
it is on but no in-cluster config is available.

A Node is deleted only when all of these hold:

- its name starts with `--name-prefix` and its `spec.providerID` is
  `one://<vmid>` (any other Node is never looked at);
- the VM id was absent (or `DONE`) in the last two consecutive successful
  listings. Presence is judged on the raw listing of every VM the user owns,
  whatever its name, plus VMs this server created and has not seen listed
  yet. Every successful listing counts, whether it came from the periodic
  sync or a cluster-autoscaler `Refresh`; a sighting resets the count, and a
  failed listing resets every count. A Node is first watched on the GC pass
  that sees it, so only listings after that pass count;
- the last successful listing is at most `--refresh-staleness` old (if it is
  older, nothing is deleted and every count is reset);
- its `Ready` condition has been non-True for at least `--node-gc-notready`,
  by `lastTransitionTime`. A Node without a `Ready` condition is kept.

The counts are read again right before each delete, which is skipped if the
VM has been seen since or the listing went stale. The delete carries `uid` and `resourceVersion` preconditions, so a Node that
changed since it was listed (for example became Ready) is left alone; a
conflict or a Node already gone is not an error. Each deletion is logged with
the Node name and VM id. Metrics: `one_autoscaler_node_gc_deleted_total`,
`one_autoscaler_node_gc_candidates` (pool Nodes whose VM was missing from at
least the last successful listing) and `one_autoscaler_node_gc_errors_total`.

RBAC (not shipped in the Helm chart; grant it to the server's service
account):

```yaml
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRole
metadata:
  name: one-autoscaler-provider-node-gc
rules:
  - apiGroups: [""]
    resources: [nodes]
    verbs: [get, list, delete]
```

A ValidatingAdmissionPolicy that limits the service account's deletes to
Nodes with the name prefix and a `one://` provider id is a sensible fence on
top of it.

## Kubelet serving CSRs

A kubelet with `rotate-server-certificates` asks for its serving certificate
through a CSR for the signer `kubernetes.io/kubelet-serving`, and someone has
to approve it. A generic approver can check the node name against a pattern
but cannot tell which IP addresses belong to which node, so an IP-only
request, or one that names a node and another node's IP, gets through or is
left to a human. With `--csr-approve` (off by default) the server approves
the requests of pool Nodes itself, because the OpenNebula listing tells it
which addresses each pool VM has. It uses the in-cluster service account,
like the Node GC, and fails at startup without an in-cluster config.

It watches CSRs of that signer and looks only at those whose `spec.username`
starts with `system:node:` followed by `--name-prefix`; every other CSR is
ignored. It approves a request when all of these hold, and otherwise leaves
it Pending. It never denies anything.

- the PEM `CERTIFICATE REQUEST` parses and its signature is valid;
- the subject common name is `spec.username` and the organization is exactly
  `system:nodes`, and `spec.groups` contains `system:nodes`;
- the usages are `digital signature` and `server auth`, optionally with
  `key encipherment`, and nothing else (the sets the kubelet-serving signer
  accepts);
- there is no email or URI SAN, at least one IP SAN, and at most one DNS SAN,
  which must be the node name (the username without `system:node:`);
- `spec.expirationSeconds` is unset or at most 367 days;
- the last successful listing is at most `--refresh-staleness` old;
- exactly one VM in that listing has the node name (OpenNebula does not
  enforce unique names, and two VMs of one name are never approved), and
  that VM is `ACTIVE`, not in a terminating LCM state (EPILOG, SHUTDOWN,
  CLEANUP and the like) or a `*_FAILURE` one, and not sent `terminate-hard`
  by this server since that listing (its addresses may be leased again);
- every IP SAN is an address of one of that VM's NICs (`IP`, `IP6`,
  `IP6_GLOBAL`, `IP6_ULA`; NIC aliases do not count). An IPv4-mapped IPv6
  SAN is compared as its IPv4 address; newer Go releases refuse one written
  in 16 bytes at parse time, which leaves the request
  Pending as `invalid_request`.

So the node name in the username is paired with the VM of that name, and
the addresses in the certificate with that VM's NICs. A static Node outside
the pool, or a pool Node asking for another VM's address, gets nothing.

The approver only reads the listing the server already keeps; it never
calls OpenNebula. The listing is dated when the OpenNebula list call
returns. A new VM is approvable after the first listing that shows it
ACTIVE: the periodic sync runs every minute, and every cluster-autoscaler
`Refresh` lists too. While the listing is stale, or the VM is not listed
yet or not approvable by state, the request is retried with backoff (1s
doubling to 30s) until 10 minutes after the CSR was created, then left
Pending. Any other failed check is final at once. Either way it is logged
once at info with the reason and counted.

The 10 minutes bound the retry work, not the request's validity: every
check runs against the current state. Final rejections and give-ups are
remembered by this process only, so after a restart a Pending request is
evaluated afresh and may be approved then, past the window, if it passes
every check.

The approval write is retried on a conflict or a transient API error
inside the same window. Forbidden or Invalid (RBAC or an admission policy
refusing it) is final at once and logged as a warning. The approval
condition has the reason `OneAutoscalerProviderApprove` and names the VM
id. Metrics:

- `one_autoscaler_csr_approved_total`;
- `one_autoscaler_csr_rejected_total{reason}`, requests left Pending:
  `invalid_request`, `subject`, `groups`, `usages`, `sans`, `expiration`,
  `vm_not_unique`, `ip_mismatch`, and on giving up after retries
  `listing_stale`, `vm_not_found`, `vm_not_active`;
- `one_autoscaler_csr_errors_total`, failed approval writes: each failed
  call except a conflict or a request already deleted, and one more for a request given up after
  conflicts. A request given up during the write is counted here, not in
  `csr_rejected_total`.

Outside this feature: that the kubelet holding `system:node:<name>` really
runs on the VM of that name. That binding is made when the node gets its
client certificate (bootstrap token and node-client CSR approval, see
Bootstrap tokens and Client CSR approval). Whoever holds a pool node's
client credential can get a serving certificate for that node's own
addresses, and no others.

A cluster-wide approver for the same signer must not approve pool usernames,
or it approves what this one leaves Pending. A ValidatingAdmissionPolicy on
`certificatesigningrequests/approval` can enforce the split: only the
provider's service account may approve `kubernetes.io/kubelet-serving`
requests of `system:node:<name-prefix>*`, and it may approve nothing else
but, with `--csr-approve-client`, the pool client requests described under
Client CSR approval, whose policy rules are listed there.

RBAC (not shipped in the Helm chart; bind it to the server's service
account):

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

## Client CSR approval

A node joins with a bootstrap token and asks for its client certificate
through a CSR for the signer `kubernetes.io/kube-apiserver-client-kubelet`.
When the token's group is bound to node-client auto-approval (the usual
`system:bootstrappers:nodes` setup), kube-controller-manager approves that
request for any node name. So a pool VM's token could get a client
certificate for any node, a static worker's included, and act as that node.
Admission policies cannot close this: CEL cannot decode the request, so it
cannot see the name inside it.

With `--csr-approve-client` (off by default) the provider approves these
requests itself, and only for the right name. The cluster side:

- set `--bootstrap-token-groups` to a group of its own, for example
  `system:bootstrappers:one-autoscaler`, and bind no node-client
  auto-approval role to that group, nor to `system:bootstrappers`, the group
  every bootstrap token carries. The provider refuses to start with
  `--csr-approve-client` while the list holds `system:bootstrappers:nodes`,
  the flag's default, and the chart refuses to render;
- keep the pool group able to create CSRs (the `system:node-bootstrapper`
  ClusterRole) so the kubelet can ask;
- grant the RBAC and run the admission policy below.

It needs per-VM tokens (`--bootstrap-token-ttl` above zero), and the
provider refuses to start without them: every token it mints is recorded in
memory as token id, VM name and mint time, at the first mint and at every
re-mint. The approver watches CSRs of that signer and handles those whose
`spec.username` is `system:bootstrap:<id>`. A request whose token id is not
recorded and whose groups lack a `--bootstrap-token-groups` group is
another node's (a static worker's) and is ignored. Otherwise it approves a
request when all of these hold, and leaves it Pending when one does not. It
never denies anything.

- the request is not approved, denied or failed already, and was created
  less than 10 minutes ago;
- `<id>` was minted by this process; call its VM's name X;
- the request was created no earlier than one minute (clock skew) before
  that mint, so a request made with an older token that had the same id is
  not approved for X (`stale_token`);
- `spec.groups` contains every group of `--bootstrap-token-groups`;
- X starts with `--name-prefix`;
- the PEM `CERTIFICATE REQUEST` parses (ECDSA or RSA) and its signature is
  valid;
- the subject is exactly common name `system:node:X` and organization
  `system:nodes`, one attribute of each, and no other attribute;
- there is no DNS, IP, email or URI SAN (other extensions are not checked);
- the usages contain `client auth` and `digital signature`, optionally
  `key encipherment`, and nothing else;
- `spec.expirationSeconds` is unset or at most 367 days.

So one pool VM's token gets a client certificate for that VM's node name
and no other, and a token minted for another pool VM gets that VM's name
only.

The mint time is read from the provider's clock and the creation time from
the API server's. The provider's clock must not run ahead of the API
server's by more than the one minute of slack plus a VM's boot time (mint
to CSR), or a legitimate request is left Pending as `stale_token`, which is
final. Keep both on NTP.

A record is kept until one hour after its token expires, then dropped at
the next mint. A request can only be made while the token is valid and is
given up 10 minutes after creation, so the hour covers it with room for
clock skew. Deleting a VM does not drop its records early; its token stays
valid until it expires, as before. The records are lost on restart: a
request whose token was minted before the restart stays Pending as
`unknown_token`, the node never joins, and cluster-autoscaler's
`--max-node-provision-time` (15 minutes by default) removes the VM. At the group's
minimum size cluster-autoscaler keeps an unregistered node (unless
`--force-delete-unregistered-nodes` is set), so delete the VM by hand.

Each request left Pending is logged once at info with the reason and the
token id, and counted. The approval condition has the reason
`OneAutoscalerProviderApprove` and a message naming the VM. A failed
approval write is retried inside the 10 minutes, as for serving CSRs; one
still failing when the window closes is logged as `csr approval gave up`.
Metrics:

- `one_autoscaler_csr_client_approved_total`;
- `one_autoscaler_csr_client_rejected_total{reason}`, requests left Pending:
  `unknown_token`, `stale_token`, `too_old`, `groups`, `invalid_request`,
  `subject`, `sans`, `usages`, `expiration`;
- `one_autoscaler_csr_errors_total`, shared with serving CSRs: each failed
  call except a conflict or a request already deleted, and one more for a request given up after
  conflicts. A request given up during the write is counted here, not in
  `csr_client_rejected_total`.

`--csr-approve` and `--csr-approve-client` are independent; either starts
the approver. RBAC (not shipped in the Helm chart; one ClusterRole may list
both signers):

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

Admission policy. CEL cannot read the common name inside the request, but
it can check everything around it, which keeps a stray approval binding
from approving pool-group requests and keeps the provider to its own kind
of request. It does not stop a stolen provider credential: with it, anyone
can mint a pool-group token (the Secret create right), ask for any node
name with it, and approve that request as the provider, and nothing in
admission can see the name. Treat the provider's service account as able to
issue any node's client certificate, and keep its RBAC grant for the time
you need it (see Bootstrap tokens). Run a ValidatingAdmissionPolicy on
UPDATE of `certificatesigningrequests/approval` with these rules (the pool
group is the one in `--bootstrap-token-groups`):

- the provider's service account may add an Approved condition to a
  `kubernetes.io/kube-apiserver-client-kubelet` request only when
  `spec.username` starts with `system:bootstrap:` and `spec.groups`
  contains the pool group (with `--csr-approve`, also to the serving
  requests above), and to nothing else;
- every other user, kube-controller-manager included, may not add an
  Approved condition to a request whose `spec.groups` contains the pool
  group. Denying one stays possible.

Rollout order:

1. The cluster side: the RBAC above, the approval policy, the binding of
   `system:node-bootstrapper` to the pool group, and the token Secret
   policy (see Bootstrap tokens), which pins `auth-extra-groups` as base64
   and must accept the new group. Either let it accept both the old and
   the new value during the switch and only the new one afterwards, or
   change it in the same step as the provider with no scale-up in flight.
2. The token group change (`--bootstrap-token-groups`) and
   `--csr-approve-client` together, in one provider rollout, since the
   provider refuses the flag while the old group is set. Tokens minted
   before it keep the old group until they expire (at most the TTL), and
   their nodes join the old way meanwhile.

Roll back in reverse: widen the token Secret policy to both values first
(if it was narrowed to the new one), then the provider, flag off and the old
group together, then narrow that policy to the old value, then the approval
policy, the binding and the RBAC. Roll back with no scale-up in flight: a VM mid-join holds a
pool-group token, the flag is now off and the policy denies every other
approver, so its request stays Pending and cluster-autoscaler removes the
VM after `--max-node-provision-time` (at minimum size, see above).

## Bootstrap tokens

By default every VM boots with the same `cluster.token` from the worker
config, a long-lived credential. With `--bootstrap-token-ttl` (opt in, `0`
disables it, otherwise `1m` to `55m`) the server mints one token per VM
instead. After the VM exists on HOLD and before its CONTEXT is written, it
creates a Secret `bootstrap-token-<id>` in `kube-system` and sets
`cluster.token` of that VM's config to `<id>.<secret>`. The token expires
after the TTL, and the token cleaner (below) deletes the Secret then.
Nothing else is read, updated or deleted: the only API call is a Secret
create. If minting fails the VM is terminated like any other failed step and
the request becomes a failed provision.

The Secret has type `bootstrap.kubernetes.io/token`, the keys `token-id`,
`token-secret`, `expiration` (RFC 3339, UTC), `usage-bootstrap-authentication`
(`true`), `auth-extra-groups` (from `--bootstrap-token-groups`) and
`description`, the label `app.kubernetes.io/managed-by=one-autoscaler-provider`
and the annotation `one-autoscaler-provider/vm-id`. The token id and secret
are random, 6 and 16 characters of `[a-z0-9]`. The log line carries the token
id, the expiry, the VM id and name, never the secret. Metrics:
`one_autoscaler_bootstrap_tokens_minted_total` and
`one_autoscaler_bootstrap_token_errors_total`.

The TTL clock starts when the token is minted, while the VM is still on HOLD.
It must cover the wait until placement (up to `--placement-timeout`) plus
boot to Ready; a first boot can take minutes. Keep it as short as that
allows. A token whose VM failed later in the create path
is not deleted by the server; it expires on its own.

Expired Secrets are removed by the `tokencleaner` controller of
kube-controller-manager. It is off by default upstream and on in kubeadm and
Talos clusters. Without it expired Secrets accumulate in `kube-system`;
authentication still refuses them.

It needs the in-cluster config, like the Node GC. Grant the server's service
account a Role in `kube-system` (not shipped in the Helm chart):

```yaml
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  name: one-autoscaler-provider-bootstrap-tokens
  namespace: kube-system
rules:
  - apiGroups: [""]
    resources: [secrets]
    verbs: [create]
```

Bind it to the service account with a RoleBinding in `kube-system`.

The right to create Secrets in `kube-system` is broad, so a
ValidatingAdmissionPolicy that fences it is strongly recommended. Scope it
to requests from the provider's service account and have it require, for a
CREATE:

- type `bootstrap.kubernetes.io/token`;
- name matching `^bootstrap-token-[a-z0-9]{6}$`, and not the name of a token
  the cluster may need to recreate itself (create cannot overwrite one that
  exists, but could claim the name while it is absent);
- no data keys other than `token-id`, `token-secret`, `expiration`,
  `usage-bootstrap-authentication`, `auth-extra-groups` and `description`,
  and `token-id`, `token-secret` and `expiration` present;
- `auth-extra-groups` equal to the group you allow (during a group switch,
  either of two; see the rollout under Client CSR approval) and
  `usage-bootstrap-authentication` equal to `true`, both compared as their
  base64 encodings (see below);
- the label `app.kubernetes.io/managed-by=one-autoscaler-provider`;
- no finalizers and no ownerReferences.

The policy should deny UPDATE and DELETE of Secrets by that account outright.

Admission CEL sees Secret `data` values as base64 text and has no decoder, so
such a policy cannot check the expiry, that the name matches `token-id`, or
the token's format. A correctly running provider stays within its own TTL (at
most 55m, which also leaves room for clock skew if a validating webhook caps
expiry at one hour), but anyone holding the provider's service account
credential can create a join token with any expiry, and it outlives revoking
that account until the Secret is deleted. Only a webhook can bound that. Keep
the RBAC grant for the time you need it, and check for leftover tokens with
the label above when you remove it.

Residual risk: a live bootstrap token that belongs to a group bound to
node-client CSR auto-approval (the usual `system:bootstrappers:nodes` setup)
lets whoever holds it obtain a client certificate for any node name. The
fence cannot prevent that, since it is what the token is for. A per-VM token
shrinks the window to the TTL and keeps one VM's token from outliving it, but
keep the TTL short and the group list narrow. Client CSR approval
(`--csr-approve-client`, above) closes it for a token taken from a pool VM:
the pool tokens then sit in a group with no auto-approval, and the provider
approves each only for its own VM's node name. It does not close it for
whoever holds the provider's service account credential, who can mint a
pool token and approve any name; that is why the grant should be short.

## Configuring cluster-autoscaler

Run cluster-autoscaler with `--cloud-provider=externalgrpc` and
`--cloud-config=<file>`. The file:

```yaml
address: one-autoscaler-provider.example.svc:8086
grpc_timeout: 5s
# mTLS, all three or none:
cert: /etc/ca-client/tls.crt
key: /etc/ca-client/tls.key
cacert: /etc/ca-client/ca.crt
```

Without `cert` the client connects without TLS; then restrict who can reach the
port, because a caller can create and delete VMs.

### Turning on mTLS

1. Issue a server certificate and a client certificate from a CA both sides
   trust. The server certificate needs the `server auth` usage and a SAN that
   matches the host in `address:` (for the chart, `<fullname>.<namespace>.svc`).
   The client certificate needs `client auth`.
2. Mount the server pair and the CA that signed the client certificate into
   the provider pod and pass `--tls-cert`, `--tls-key` and `--tls-client-ca`
   (the chart takes them as `args.tls-*`). The server then refuses a client
   without a certificate from that CA.
3. Mount the client pair and the CA that signed the server certificate into
   the cluster-autoscaler pod and set `cert`, `key` and `cacert` in its
   cloud config. The chart renders them from `clusterAutoscaler.cloudConfig.tls`
   when `clusterAutoscaler.cloudConfig.create` is set; the three paths are
   paths inside the cluster-autoscaler pod.

Both sides read the files once, at start. After a renewal, restart both pods
(a reloader that watches the Secret does it). Until then the old certificates
stay in use.

## Helm chart

`chart/one-autoscaler-provider` deploys the server; it is published as
`oci://ghcr.io/alekc/charts/one-autoscaler-provider` and documented in its own
README. It can render the cloud-config Secret and a CiliumNetworkPolicy that
admits only cluster-autoscaler to the gRPC port, and refuses to render a gRPC
port with neither that policy nor mTLS unless told to.

## Releasing

A `v<semver>` tag runs `.github/workflows/release.yml`: the tests, then the
image `ghcr.io/alekc/one-autoscaler-provider` (tags `vX.Y.Z` and `X.Y.Z`) and
the chart `oci://ghcr.io/alekc/charts/one-autoscaler-provider` at `X.Y.Z`.
A prerelease tag such as `v0.2.0-rc.1` publishes image `v0.2.0-rc.1` and
`0.2.0-rc.1`, and chart `0.2.0-rc.1`.

A new GitHub Container Registry package is private. Visibility can only be
changed in the GitHub web UI (the package's settings, "Change visibility"),
not through the API, so the first release needs these steps once:

1. Push `main` and wait for the `ci` workflow to pass.
2. Tag and push, for example `git tag v0.1.0 && git push origin v0.1.0`, and
   wait for the `release` workflow to pass.
3. Make both packages public: `one-autoscaler-provider` and
   `charts/one-autoscaler-provider`, each under the account's Packages tab.
4. From a machine without ghcr credentials, check that anonymous pulls work:
   `docker pull ghcr.io/alekc/one-autoscaler-provider:0.1.0` and
   `helm pull oci://ghcr.io/alekc/charts/one-autoscaler-provider --version 0.1.0`.
5. Pin the image digest from the release run's summary in your values
   (`image.digest`).

Later releases reuse the packages and keep their visibility.

## Upgrading cluster-autoscaler

Run the provider against the cluster-autoscaler minor that matches the
cluster's Kubernetes minor. `hack/cluster-autoscaler-version` names the
release the provider is built and tested against, and the `proto-drift` CI job
(`hack/check-ca-proto.sh`) fails unless both hold:

- `proto/externalgrpc.proto`, `externalgrpc.pb.go` and
  `externalgrpc_grpc.pb.go` are byte for byte the files under
  `cluster-autoscaler/cloudprovider/externalgrpc/protos/` at tag
  `cluster-autoscaler-<version>`;
- `contracttest/go.mod` pins `k8s.io/autoscaler/cluster-autoscaler` (and its
  `apis` replace) to that tag's commit.

Renovate opens a pull request when a patch release of the pinned minor comes
out. It changes only the version file, so `proto-drift` fails and the pull
request never merges by itself. To finish it, or to move to a new minor by
hand:

1. Set `hack/cluster-autoscaler-version` to the release (Renovate's pull
   request already has), then copy the three files from the tag into `proto/`
   unchanged.
2. In `contracttest/go.mod`, replace the `replace` block with the one in
   `cluster-autoscaler/go.mod` at the tag (Go ignores a dependency's replaces,
   and Renovate leaves this module's `k8s.io` pins alone), except its
   `k8s.io/autoscaler/cluster-autoscaler/apis => ./apis` line: keep that one
   as `=> k8s.io/autoscaler/cluster-autoscaler/apis <the tag's pseudo-version>`,
   since `./apis` does not exist here. Then run
   `go get k8s.io/autoscaler/cluster-autoscaler@<commit>` and `go mod tidy`.
3. Run the tests and the contract test. A proto change that adds fields is
   wire compatible (proto3 ignores unknown fields), but read the diff: a new
   field may be something cluster-autoscaler now expects the provider to fill.
4. For a new minor, change `allowedVersions` for `kubernetes/autoscaler` and for
   the `k8s.io` client libraries in `renovate.json`, and for
   `github.com/siderolabs/talos/pkg/machinery` when the cluster's Talos minor
   moves.
5. Release (above) if the provider's code or dependencies changed. The
   deployment then moves the cluster-autoscaler image and the provider together.

## Build and test

```sh
go vet ./...
golangci-lint run ./...
go test -race -count=1 ./...
(cd contracttest && go test -count=1 ./...)
docker build -t one-autoscaler-provider:dev .
```

`contracttest/` is a separate module. It builds `cmd/fake-one-server` (the
service over an in-memory OpenNebula, not part of the image) and drives it
through the pinned cluster-autoscaler release's own externalgrpc client. It lives in its own
module because both sides register the same protobuf package, so they cannot
share a process, and so this module stays free of the cluster-autoscaler
dependency.

## Availability

The Deployment runs one replica, by design. The queue of accepted requests,
the marks on VMs already sent `terminate-hard` and the failed-provision
placeholders live in memory, so two replicas would disagree about all three.
Both would also run Node GC and CSR approval. Do not scale it up; a restart is
the recovery path.

A restart loses the queued requests that the worker had not started and the
placeholders of failed provisions. cluster-autoscaler sees the lower target
and asks again on its next loop. It does not lose VMs: the new process lists
them from OpenNebula by name prefix and owner, so a VM that was created and
released is counted and reported as before, and no second one is made for it.

A VM left on HOLD without user data, because the process died between the
allocation and the context update, is also rediscovered and counted. It is
reported as creating until it is older than `--placement-timeout`, then as
failed (`one-stuck-on-hold`), which makes cluster-autoscaler delete it. The
new process never fills in its user data or releases it. With `talos-api`
the same VM has no user data by design, and the new process never releases it
either; the push, which only targets running VMs, does not touch it.
A HOLD VM already older than `--provision-error-window`, for example after a
long outage, is no longer flagged: it is reported as creating without error
info. Delete it by hand if it is still listed after cluster-autoscaler's
`--max-node-provision-time`. A graceful stop during a
provision rolls the in-flight VM back, and cluster-autoscaler asks again.

## Known limits

- Accepted requests and failed provisions are held in memory. A restart loses
  both; cluster-autoscaler asks again on its next loop. A VM left on HOLD by a
  crash is reported failed after `--placement-timeout` if it is still younger
  than `--provision-error-window`, and cluster-autoscaler then deletes it. An
  older one is reported as creating without error info; delete it by hand if
  it is still listed after `--max-node-provision-time`.
- The push to a Talos node was verified against a fake maintenance server and
  the Talos 1.13 sources only, not against a real node, and the Cilium egress
  rules were only rendered.
- The OpenNebula calls were verified against a fake and the goca and OpenNebula
  7.0.1 sources only. Not exercised live: CONTEXT merge on a HOLD VM, resolving
  the user id with `one.user.info(-1)`, the kubelet registering with the
  patched provider id, and the NIC addresses in the `one.vmpool.info`
  listing that CSR approval matches against. If a listing lacked them,
  every pool CSR would fail with `ip_mismatch` and stay Pending, never be
  approved wrongly.
- Membership is decided from the last listing plus a re-read of each VM before it
  is deleted; between listings the group can briefly differ from OpenNebula.
- Pricing and per-group options are not implemented (`Unimplemented`, which
  cluster-autoscaler tolerates); GPU calls return empty values.
