# Changelog

## Unreleased

### Added

- `--vcpu` (chart `args.vcpu`) sets the guest vCPU count independently of
  the OpenNebula CPU reservation. Omit it to keep using `--cpu` for both.

- Node client CSR approval, opt in with `--csr-approve-client` (chart
  `args.csr-approve-client`). A pool token in a group bound to node-client
  auto-approval could get a client certificate for any node name; with the
  pool tokens moved to a group of their own (for example
  `system:bootstrappers:one-autoscaler`) and no auto-approval for it, the
  provider approves a `kubernetes.io/kube-apiserver-client-kubelet` CSR from
  `system:bootstrap:<id>` only when it minted `<id>` no more than a minute
  after the request was created, the groups carry every
  `--bootstrap-token-groups` group, the VM name has the pool prefix, the
  request is signed, its subject is exactly `system:node:<that VM's name>` in
  `system:nodes`, it has no SAN, its usages are `client auth` and `digital
  signature`, optionally with `key encipherment`, and it is under 10 minutes
  old. It never denies. Needs `--bootstrap-token-ttl` and
  `--bootstrap-token-groups` without `system:bootstrappers:nodes`; the
  startup and the chart render refuse it otherwise. The token id to VM name
  and mint time record lives in memory, one hour past each token's expiry,
  and is lost on restart, which leaves such a request Pending. Metrics
  `one_autoscaler_csr_client_approved_total` and
  `one_autoscaler_csr_client_rejected_total{reason}`. RBAC (approve on the
  signer `kubernetes.io/kube-apiserver-client-kubelet`), the admission
  policy rules and the rollout order are documented in the READMEs.
- `--pool-taint-effect` (default `NoSchedule`): the pool taint's effect on
  the template node cluster-autoscaler simulates. `PreferNoSchedule` lets any
  pending pod that otherwise fits scale the pool up; set the same effect in the Talos worker config.
- `--worker-config-delivery=talos-api` (chart `workerConfigDelivery`): a new
  VM gets no `USER_DATA`, and once it runs the provider pushes the worker
  config to its Talos maintenance API on port 50000, as `talosctl apply-config
  --insecure` does. A node that completes the handshake with ALPN `h2` and
  sends no alert is taken as in maintenance mode, and the bootstrap token
  (optional, `--bootstrap-token-ttl`, at least 2 x (2 x `--call-timeout` +
  10s) in this mode) is minted only then. A node that
  already demands a client certificate is left alone. IPv4 only. The default
  stays `user-data`.
- `--config-push-timeout` (default `5m`, counted from the OpenNebula start
  time of the VM): a VM that got no config by then is terminated and replaced
  by a `one-config-push-failed` provision; a VM that got its config and never
  joined goes 3 minutes later. Only a VM created less than
  `--provision-error-window` ago is terminated; an older one gets one warning
  and is left alone. A VM it terminated that stays listed and RUNNING with no
  Node is terminated again, with no second placeholder; it is not counted in
  the target while its placeholder is listed, and counts again once that is
  gone. The placeholder counts toward the target and may cause autoscaler
  backoff.
  The sum with `--placement-timeout` and a 3 minute join allowance must fit
  in `--provision-error-window`.
- Metrics `one_autoscaler_config_pushes_total{result}` and
  `one_autoscaler_config_push_pending`.
- The `probe-talos <ip>` subcommand: one read only handshake that prints
  `maintenance`, `configured`, `not_ready` or an error.
- Chart `networkPolicy.talosAPI` (egress to the pool VMs and to the
  `remote-node` entity) and `chart/ci-values-talosapi.yaml`. With `talos-api`
  the chart mounts the ServiceAccount token and allows `kube-apiserver`
  egress, and refuses a network policy with no `talosAPI` entries or a port
  other than 50000. A security group on 50000 limits who can configure a node
  but does not authenticate the host.
- README section on worker config delivery: why `USER_DATA` keeps secrets in
  OpenNebula, and the residual that the push is encrypted but not
  authenticated.

- An INFO log line, `vm terminate sent` with the VM `id` and `name`, for each
  `terminate-hard` a delete request sends.
- Chart value `clusterAutoscaler.cloudConfig.tls` (`cert`, `key`, `cacert`).
  When set, the rendered cloud-config carries them, so the chart can create the
  cloud-config for an mTLS provider.
- Unit tests for the mTLS server (no certificate, a certificate from another
  CA, a good certificate) and a contract test for a provider restart.
- A `govulncheck` job in CI for both modules.
- README sections on turning on mTLS and on availability.
- `hack/cluster-autoscaler-version` and a `proto-drift` CI job that fails when
  `proto/` or `contracttest`'s cluster-autoscaler pin no longer match that
  release. Renovate (`renovate.json`) proposes patch releases of the pinned
  minor there, and keeps Go modules, actions and the Dockerfile current.

### Changed

- Error text from the node's apid and from a failed token Secret create is
  no longer logged or wrapped; only the gRPC code or a fixed category is.
- The startup in `talos-api` mode needs the Node list RBAC and exits naming it
  when the first list fails.
- The `bootstrap token minted` log line also carries the VM `name`, and the
  CSR approver's `csr approved` and `csr not approved` lines the `signer`.
- The Go toolchain is pinned to go1.26.12 in both modules, and the image
  builder is pinned to that version by digest. With golang.org/x/net
  v0.64.0 this fixes GO-2026-7037, GO-2026-7039, GO-2026-7049, GO-2026-7051
  and GO-2026-7052, reachable through the OpenNebula client.
- The chart no longer refuses `clusterAutoscaler.cloudConfig.create` with the
  `tls-*` args. It now requires `cloudConfig.tls` then, requires the three
  paths together, and refuses them without the `tls-*` args.

## 0.3.0

### Added

- Kubelet serving CSR approval for pool Nodes, opt in with `--csr-approve`.
  The provider approves a `kubernetes.io/kubelet-serving` CSR from
  `system:node:<name-prefix>*` only when it is a well formed node serving
  request (usages `digital signature` and `server auth`, optionally `key
  encipherment`), exactly one pool VM in a fresh listing has the node name
  and is ACTIVE, neither terminating, failed nor sent `terminate-hard` by
  this server, and every IP SAN is a NIC address of that VM. It never
  denies. Retries are bounded to 10 minutes after the CSR was created;
  that bounds the work, not validity, since every check runs against the
  current state. Final rejections are remembered per process only, so a
  Pending request is evaluated afresh after a restart and may be approved
  then. It needs a ClusterRole with `get`, `list`, `watch` on
  `certificatesigningrequests`, `update` on
  `certificatesigningrequests/approval` and `approve` on the
  `kubernetes.io/kubelet-serving` signer.
- Metrics `one_autoscaler_csr_approved_total`,
  `one_autoscaler_csr_rejected_total{reason}` (requests left Pending,
  including give-ups after retryable misses) and
  `one_autoscaler_csr_errors_total` (failed approval writes, including
  give-ups during the write).
- The VM listing keeps the NIC addresses of each VM.
- Chart value `args.csr-approve`.

### Changed

- The `serving` log line reports `csr_approve`.
- A listing is dated when the OpenNebula list call returns, not after the
  lease lookup that follows it in the periodic sync.

## 0.2.0

### Added

- Per-VM Kubernetes bootstrap tokens, opt in with `--bootstrap-token-ttl`
  (`1m` to `55m`, `0` disables minting; 55m leaves room for clock skew
  under an admission policy capping expiry at one hour) and
  `--bootstrap-token-groups`. The provider creates one Secret per VM in
  `kube-system` and sets `cluster.token` in that VM's machine config. It needs
  a Role granting `create` on `secrets` in `kube-system`.
- Metrics `one_autoscaler_bootstrap_tokens_minted_total` and
  `one_autoscaler_bootstrap_token_errors_total`.
- Chart values `bootstrapToken.ttl`, `bootstrapToken.groups` and
  `deploymentAnnotations`.

### Changed

- With minting off (`--bootstrap-token-ttl` 0, the default), startup now
  requires a non-empty `cluster.token` in the worker config. This is a
  deliberate change from 0.1.0, which accepted a config without one.
- The `serving` log line reports `bootstrap_token_ttl`.

## 0.1.0

- Initial release.
