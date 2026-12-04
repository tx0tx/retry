# Changelog

## 0.5.0 (2026-12-04)


### ⚠ BREAKING CHANGES

* **retry:** the stage-level API of pkg/retry and every adapter signature changed.
* the stage packages and adapter import paths are removed.

### refactor

* move stage packages to internal and rename adapter packages ([0c663b8](https://github.com/tx0tx/retry/commit/0c663b835cfa2d3e38153af898a2af18978d1727))


### Features

* **retry:** rebuild the caller-facing API around retry.New, Do and Policy ([34fdccd](https://github.com/tx0tx/retry/commit/34fdccdde9fc26dc83b226a9b7f983cfb9332a05))
