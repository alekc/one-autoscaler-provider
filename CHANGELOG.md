# Changelog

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
