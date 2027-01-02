# Releasing TynBase

This guide covers the database repository. Website deployments follow their own workflow. The workspace version `0.0.0` marks development, and Cargo publishing stays disabled.

## Choose a version

Use [Semantic Versioning](https://semver.org/spec/v2.0.0.html). Write the version without a prefix in Cargo and the changelog. Prefix Git tags with `v` and name GitHub releases `TynBase v<version>`. For example, a first experimental build could be called `TynBase v0.1.0-alpha.1`. This example reserves no version or date.

| Stage | What readers can expect |
| --- | --- |
| Alpha (`0.1.0-alpha.1`) | A reproducible experiment with stated limitations. Use disposable data. |
| Beta (`0.1.0-beta.1`) | The advertised workflows have end-to-end coverage. Compatibility can still change. |
| Release candidate (`0.1.0-rc.1`) | The intended scope is frozen. Verify installation, upgrades and recovery where applicable. |
| Numbered release (`0.1.0`) | The documented scope passed review. The public interface is still evolving during 0.x. |

Increment the suffix for a new build at the same stage. During 0.x, use a minor bump for new features or breaking changes and a patch bump for compatible fixes. Before 1.0, define the supported CLI, exit codes, report formats and data compatibility. From 1.0 onward, bump major for incompatible changes, minor for backward-compatible additions and patch for compatible fixes.

## Prepare a release PR

1. Select the candidate scope from changes merged into `main`. Identify the previous published tag, if any. Check direct commits too, especially for the first release.
2. Update `workspace.package.version` in [Cargo.toml](../Cargo.toml) and the corresponding [Cargo.lock](../Cargo.lock) entries together. Preserve dependency pins unless a separate change justifies an upgrade. [versions.toml](../versions.toml) tracks tools.
3. Move the relevant [Unreleased](../CHANGELOG.md#unreleased) entries under `## <version> - YYYY-MM-DD`, using the publication date. Leave an empty Unreleased heading. Remove the initial no-releases sentence for the first release. Use Added, Changed, Deprecated, Removed, Fixed, Security and Limitations as applicable.
4. Describe any incompatible changes, migration steps and rollback limits. Follow the [case format rules](testing.md) for format changes. State which existing seeds, reports and data remain usable.

## Check the candidate

- [ ] Record the candidate SHA on `main` and the tested PR head SHA. The [check workflow](../.github/workflows/check.yml) runs on PR heads and integration branch pushes. A merge commit on `main` does not automatically get its own run.
- [ ] Verify `check`, `prep`, `clean-build` and `required` passed for the tested SHA. Compare the two trees with `git diff --exit-code <tested-sha> <candidate-sha> --`. If they differ, run the checks on the candidate through an integration branch before proceeding. The [CI runner](../ci/run) has no working `release` suite.
- [ ] Review security scans and dependencies. Resolve release-blocking findings and document any remaining limitations. Check the public package for secrets and private data.
- [ ] Match every claim to the candidate. Distinguish measured performance from correctness checks and identify excluded or unfinished tests. Link public evidence only.
- [ ] For distributed binaries, test the documented installation and recovery path on each supported platform. Publish SHA-256 checksums for each artifact. For a source-only release, say so and verify the documented build.
- [ ] Obtain independent review and explicit maintainer approval for this version, commit and publication. A passing build alone does not authorize a release.

## Prepare GitHub notes and publish

Use **Generate release notes** in GitHub for the approved candidate. The [category configuration](../.github/release.yml) groups merged PRs by existing labels. The final wildcard catches unlabeled work. This configuration cannot tag, publish or deploy code.

Compare the generated list with the changelog and commit history. Lead with what changed for users, supported environments, known limitations and upgrade guidance. Review automatically included links and contributor credits. Mark alpha, beta and RC builds as prereleases and keep them off Latest.

After approval, publish only the reviewed commit. Verify the tag target, release visibility, notes and any downloads. If a problem emerges, flag the affected version, explain how to return to the last compatible version or restore a verified backup, and issue a corrected version. Never move a published tag or replace its artifacts in place.
