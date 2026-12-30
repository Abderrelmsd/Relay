# Changelog

All notable changes to Relay are recorded here. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions follow [Semantic Versioning](https://semver.org/). While the major version is 0, a minor version can contain breaking changes.

## [Unreleased]

### Added

- `IBreakerStore`: circuit-breaker state is behind an abstraction. `InMemoryBreakerStore` is the default and keeps the previous per-process behaviour.
- `PostgresBreakerStore` and `AddRelayPostgresBreakers`: breaker state shared by every instance, with an atomically claimed probe slot that expires after `LeaseDuration`.
- `BreakerSnapshot`: one read of the breaker state per pass, so a closed destination costs no extra store call.

### Changed

- The package version is 0.5.0.
- `DestinationBreakers` (internal) is now asynchronous and goes through `IBreakerStore`.

- Requires .NET 11 (was .NET 10), with the newest stable libraries; the package version is 0.4.0.
- `Relay.Wolverine` uses Wolverine 7.
- Now includes the work from the feature branches (`feature/no-wolverine`, `feature/stores`); the package version is 0.3.1. Earlier history lives on those branches.
- NuGet package ID is now `Abderrelmsd.Relay` (the `Abderrelmsd.` prefix avoids clashes on nuget.org). Namespaces and assembly names are unchanged. Packages come from nuget.org, so the GitHub Packages feed and its sign-in are gone from `nuget.config` and CI.
- Package version set to 0.3.0, the version the other packages in this set already depend on.

### Added

- GitHub Actions workflow that restores, builds, tests and packs on every push and pull request.
- `SECURITY.md` and this changelog.
- Package license (MIT) and tags in the NuGet package metadata.

### Removed

- Names of unreleased packages from the feed mapping in `nuget.config`.

## [0.3.0]

The version current when this repository was made public. Earlier history was not kept in this file.
