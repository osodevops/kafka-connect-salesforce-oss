---
title: Releasing
description: Release automation with release-please and Maven Central publishing.
sidebar_position: 3
---

# Releasing

Releases are fully automated:

1. **Conventional commits** (`feat:`, `fix:`, `feat!:` …) on `main` drive
   [release-please](https://github.com/googleapis/release-please), which maintains a
   release PR with the version bump and `CHANGELOG.md`.
2. **Merging the release PR** creates the `vX.Y.Z` tag and GitHub Release.
3. The **release workflow** then:
   - validates that the tagged POM version matches the tag (refusing `-SNAPSHOT`),
   - builds and tests everything,
   - attaches the four connector plugin ZIPs to the GitHub Release (a separate job, so the
     downloads never wait on Maven Central),
   - deploys the library modules to **Maven Central** (Sonatype Central Portal,
     `sh.oso` namespace), signed, with sources and javadoc. The plugin ZIPs are not
     deployed to Central; they ship on GitHub Releases only.

## Re-running part of a release

Run the **Release** workflow by hand (`workflow_dispatch`) with the version, for example
`0.3.0`. It validates and builds the tagged commit. Untick `publish_to_central` to only
(re)attach the plugin ZIPs, for example when Maven Central is unavailable; run it again with
the box ticked once Central is back. Re-attaching replaces the ZIPs already on the release.

## Required repository secrets

| Secret | Purpose |
|---|---|
| `CENTRAL_USERNAME` / `CENTRAL_TOKEN` | Sonatype Central Portal user token |
| `MAVEN_GPG_PRIVATE_KEY` | ASCII-armored GPG private key for artifact signing |
| `MAVEN_GPG_PASSPHRASE` | Its passphrase |

## Manual deploy

For a one-off local deploy with the same profile:

```bash
export CENTRAL_USERNAME=... CENTRAL_TOKEN=... MAVEN_GPG_PASSPHRASE=...
mvn clean deploy -s release/m2-settings.xml -Prelease -DskipTests
```

## Maven coordinates

```xml
<dependency>
  <groupId>sh.oso</groupId>
  <artifactId>sf-core</artifactId>
  <version><!-- latest release --></version>
</dependency>
```

The connector artifacts (`connect-salesforce-source`, `connect-salesforce-sink`,
`connect-salesforce-pe-sink`, `connect-salesforce-streaming-source`) are published the
same way; most users want the plugin ZIPs from GitHub Releases instead.
