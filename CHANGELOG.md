# Changelog

## Unreleased

### Added

- An INFO log line, `vm terminate sent` with the VM `id` and `name`, for each
  `terminate-hard` a delete request sends.
- Chart value `clusterAutoscaler.cloudConfig.tls` (`cert`, `key`, `cacert`).
  When set, the rendered cloud-config carries them, so the chart can create the
  cloud-config for an mTLS provider.
- Unit tests for the mTLS server (no certificate, a certificate from another
  CA, a good certificate) and a contract test for a provider restart.
- A `govulncheck` job in CI for both modules.
- README sections on turning on mTLS and on availability.

### Changed

- The Go toolchain is pinned to go1.26.11 in both modules, and the image
  builder is pinned to that version by digest.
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
