# Changelog

## 0.2.1 (2026-12-06)

- Dependency updates:
  - Bump the actions group with 3 updates (#7)
  - Bump the go group with 7 updates (#8)

## 0.1.3 (2026-11-17)

- Releases also publish the test fixture plugin (`steampipe-plugin-fixture-<os>_<arch>`), so catalog harvests can run the executable examples the way CI does.

## 0.1.2 (2026-11-16)

- Bump vgi-go to 0.42.2.
- CI tooling (haybarn-unittest, lint helpers) runs on Python 3.14.

## 0.1.1

- Catalog and schema docs are overviews instead of object lists, and schemas have their own one-line comments (vgi-lint 2.8: VGI173, VGI102).

## 0.1.0

First release: hosts Steampipe plugins (local binaries or OCI images from ghcr.io,
digest-verified and cached) over the steampipe-plugin-sdk gRPC protocol. Each plugin
becomes a schema and each plugin table a table; key-column filters are pushed down as
quals and re-applied exactly; required key columns become required filters;
connection credentials come from `TYPE steampipe` secrets.

Targets: vgi-go 0.42 · VGI protocol 3.3 · Haybarn 2.0.0rc11 · steampipe-plugin-sdk v5.14 · vgi-lint-check 2.x (unpinned)
