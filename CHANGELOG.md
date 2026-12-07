# Changelog

## 0.2.0

### Added

- Per-VM Kubernetes bootstrap tokens, opt in with `--bootstrap-token-ttl`
  (`1m` to `1h`, `0` keeps the old behaviour) and
  `--bootstrap-token-groups`. The provider creates one Secret per VM in
  `kube-system` and sets `cluster.token` in that VM's machine config. It needs
  a Role granting `create` on `secrets` in `kube-system`.
- Metrics `one_autoscaler_bootstrap_tokens_minted_total` and
  `one_autoscaler_bootstrap_token_errors_total`.
- Chart values `bootstrapToken.ttl`, `bootstrapToken.groups` and
  `deploymentAnnotations`.

### Changed

- With `--bootstrap-token-ttl` unset, startup now fails when the worker
  config has no non-empty `cluster.token`, since no VM could bootstrap the
  kubelet with it.
- The `serving` log line reports `bootstrap_token_ttl`.

## 0.1.0

- Initial release.
