# Versioning and support policy

## Version numbers and cadence {#versions}

The [package manifest](https://github.com/future-agi/trajectdb/blob/main/Cargo.toml) uses major, minor and patch numbers. A release tag identifies a specific source snapshot. The development branch can carry changes after a release without changing the package version. Record the commit or image digest with deployment records.

The [changelog](index.md) records release dates. It is a history, not a fixed release schedule. Development changes made after a release are listed in the Unreleased section of the changelog until the next release is cut. Confirm inclusion using the release tag and packaged command help.

## Unreleased changes {#unreleased}

Changes merged to the development branch after the latest release are listed under `[Unreleased]` at the top of [CHANGELOG.md](https://github.com/future-agi/trajectdb/blob/main/CHANGELOG.md). That section has no date or tag. When a release is cut, its entries move under the new version heading. A build includes an Unreleased entry only if its commit contains the change, so confirm with the commit or image digest.

## Compatibility and deprecation {#compatibility}

Treat a major version change as a migration review. For every minor or patch update check the [upgrade matrix](../operations/upgrades.md) and [compatibility notes](../reference/compatibility.md). Semantic versioning alone does not guarantee that an older process can read new files or communicate with newer peers.

Look for deprecations in release notes and migrate before removing a dependency on old behavior. The repository does not define a uniform deprecation grace period.

## Support window {#support}

Use the [security policy](../project/security.md) for supported branches and private reporting. Artifact availability and historical documentation do not extend support. Verify backport commitments with the maintainers before retaining an older release.
