# Releasing

Releases are tagged from `main` and built by GitHub Actions (`.github/workflows/release.yml`).
Maintainers listed in `CODEOWNERS` cut releases.

## Steps

1. Make sure CI and the latest `acceptance` run (integration tests) are green on `main`.
2. Update the version in `app/src/version.py` (`__version__`) and `app/frontend/package.json`
   (`version`). Both must match; a unit test checks it. Add the release notes to `CHANGELOG.md`.
   Merge that change through a pull request.
3. Tag the merge commit and push the tag:

   ```bash
   git tag -a v0.1.0 -m "v0.1.0"
   git push origin v0.1.0
   ```

4. The release workflow checks that the tag matches `__version__`, runs the tests, builds the
   frontend, and publishes a GitHub release with:
   - `automated-uc-metric-views-<tag>.tar.gz`: the repository at the tag plus the built
     `app/frontend/dist`, so it deploys without Node.js;
   - a `.sha256` checksum file.

## Verify a release

1. Download the archive and check it: `sha256sum -c automated-uc-metric-views-<tag>.tar.gz.sha256`.
2. Install it on a development workspace with `scripts/install.py --skip-build` ([INSTALL.md](INSTALL.md), Quick
   install): the archive already holds the built frontend.
3. Run discovery, then generate, create, validate and finalize one metric view.

## Versioning

Versions follow semantic versioning. A change that requires a new discovery run, a schema change in
Lakebase or new grants is called out in the release notes with the upgrade steps from
[INSTALL.md](INSTALL.md).
