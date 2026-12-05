# Changelog

## 0.4.0

Breaking.

- The collector Deployment's selector now includes `app.kubernetes.io/component: collector`, so
  the collector, the host meter and the index writer select disjoint pods. A Deployment's selector
  is immutable: **delete the collector Deployment before upgrading** (for example
  `kubectl -n <ns> delete deployment <release>-cmp-usage-collector`); the upgrade recreates it.
  The Service already selects the collector only.
- Added the host meter (`hostMeter.enabled`, off by default) and the blueprint image index writer
  (`hostMeter.indexWriter.enabled`, off by default); see `docs/host-meter.md`.
- The host meter reads the kubelets directly (`nodes/stats get`, certificate verified against the
  cluster CA), never through `nodes/proxy`.
- The host meter's ServiceAccount needs a writer entry in showback (`source: host-meter`); see
  `docs/host-meter.md`.
