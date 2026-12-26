# Changelog

## 0.1.0 (2026-12-26)


### ⚠ BREAKING CHANGES

* split cache backends into per-service pgx* submodules ([#94](https://github.com/pgx-contrib/pgxcache/issues/94))
* align pgxcache with org standards, fix P0 bugs, and modernize API ([#91](https://github.com/pgx-contrib/pgxcache/issues/91))

### Features

* add comprehensive test suite and dev environment setup ([c4582a6](https://github.com/pgx-contrib/pgxcache/commit/c4582a62b23540c8856084bd5b1c7b02ccaa7a19))
* add redis, aws, and gcp cache backend submodules ([#92](https://github.com/pgx-contrib/pgxcache/issues/92)) ([1453b6e](https://github.com/pgx-contrib/pgxcache/commit/1453b6ed9b011845bb538092fa379cbd2525c1e3))
* align pgxcache with org standards, fix P0 bugs, and modernize API ([#91](https://github.com/pgx-contrib/pgxcache/issues/91)) ([a3a9cb3](https://github.com/pgx-contrib/pgxcache/commit/a3a9cb3bdf784a8f5afe45fa632effb5e9a56e35))
* **ci:** read the ralch Nix cache ([#76](https://github.com/pgx-contrib/pgxcache/issues/76)) ([3c37443](https://github.com/pgx-contrib/pgxcache/commit/3c37443508452f1d03cebfeb74ab4b1f2ce42f79))


### Bug Fixes

* **ci:** merge with the App token so main gets its CI run ([#75](https://github.com/pgx-contrib/pgxcache/issues/75)) ([e6530c4](https://github.com/pgx-contrib/pgxcache/commit/e6530c4d038def543088b2938d40c434fbc8ea44))
* **github:** correct action versions in update.yml ([121a0a3](https://github.com/pgx-contrib/pgxcache/commit/121a0a33d368b8920e8617ac6a8f111902c6c0bf))
* implement pgx.BatchResults.Tx for pgx v5.12 ([#79](https://github.com/pgx-contrib/pgxcache/issues/79)) ([3252600](https://github.com/pgx-contrib/pgxcache/commit/325260075930a530281fdfe9b83d2a55e7bf05a0))
* implement pgx.Rows TypeMap for pgx v5.11 ([#63](https://github.com/pgx-contrib/pgxcache/issues/63)) ([d67793b](https://github.com/pgx-contrib/pgxcache/commit/d67793bc4f3aae52e79dd94fea8c3ca1554e5189))


### Code Refactoring

* split cache backends into per-service pgx* submodules ([#94](https://github.com/pgx-contrib/pgxcache/issues/94)) ([3db892c](https://github.com/pgx-contrib/pgxcache/commit/3db892cbadc72279a82256968ed6dbb90795868f))
