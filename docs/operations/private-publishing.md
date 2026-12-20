# Private Package Publishing & Live Metrics Operations Guide

TrajectDB distributes Python wheels and TypeScript packages **strictly to private registries** via [`.github/workflows/publish-private.yml`](https://github.com/future-agi/trajectdb/blob/main/.github/workflows/publish-private.yml), builds and pushes multi-arch containers to GitHub Container Registry via [`.github/workflows/release.yml`](https://github.com/future-agi/trajectdb/blob/main/.github/workflows/release.yml), and refreshes live adoption & health SVG badges via [`.github/workflows/metrics-badges.yml`](https://github.com/future-agi/trajectdb/blob/main/.github/workflows/metrics-badges.yml). The private-registry guarantee covers the registry uploads: the Python SDK goes only to a configured private index (never public PyPI) and the TypeScript SDK to GitHub Packages with restricted access. On tag pushes `release.yml` also builds the wheel and sdist and attaches them to the GitHub Release, whose visibility follows the repository.

This page is for maintainers who publish TrajectDB builds to registries they control, for example from a fork or an organization mirror.

> **Fail-Closed Privacy Guarantee:**
> - **Containers:** `release.yml` publishes to GitHub Container Registry (`ghcr.io/<org>/trajectdb`) using `GITHUB_TOKEN`. No workflow in `.github/workflows/` pushes images to Docker Hub; `metrics-badges.yml` only reads a Docker Hub pull count.
> - **Python SDK:** Before uploading, a hard fail-closed host guard requires an `https://` index URL and blocks `pypi.org`, `upload.pypi.org`, `test.pypi.org`, `files.pythonhosted.org` and `pypi.python.org` (`exit 1`), so internal builds can never leak to public PyPI.
> - **TypeScript SDK:** A hard fail-closed manifest guard requires `"name": "@future-agi/trajectdb"`, `"registry": "https://npm.pkg.github.com"`, and `"access": "restricted"`. A fork that publishes under its own scope must change `sdk/typescript/package.json` and this guard together.

---

## 1. Required GitHub Secrets & Repository Variables

Configure these in **GitHub Repository → Settings → Secrets and variables → Actions**:

| Name | Type | Target Registry | Used by | Required? | Purpose / Example |
| :--- | :---: | :--- | :--- | :---: | :--- |
| `GITHUB_TOKEN` | Built-in | GHCR + GitHub Packages npm + Releases | All three workflows | Automatic | `ghcr.io` push and GitHub Release creation with its asset uploads (`release.yml`), `@future-agi/trajectdb` npm publish (`publish-private.yml`) and metrics API queries (`metrics-badges.yml`) |
| `DOCKERHUB_USERNAME` | Secret | Docker Hub (read only) | `metrics-badges.yml` | Optional | Docker Hub account/org username used to read the pull count |
| `DOCKERHUB_TOKEN` | Secret | Docker Hub (read only) | `metrics-badges.yml` | Optional | Scoped Docker Hub token used with `DOCKERHUB_USERNAME`, which lets the badge read a private repository's pull count |
| `DOCKERHUB_REPO` | Variable | Docker Hub (read only) | `metrics-badges.yml` | Optional | Explicit repository slug (`<namespace>/trajectdb`) for the pull-count badge; defaults to `<DOCKERHUB_USERNAME>/<repository name>` |
| `METRICS_BADGES_APP_ID` | Variable | GitHub (badge branch and pull request) | `metrics-badges.yml` | Required by that workflow | ID of a GitHub App installed on the repository with Contents and Pull requests write access; the workflow pushes the badge branch and opens its pull request with the App's token, and fails without it |
| `METRICS_BADGES_APP_PRIVATE_KEY` | Secret | GitHub (badge branch and pull request) | `metrics-badges.yml` | Required by that workflow | Private key of that GitHub App |
| `PRIVATE_PYPI_URL` | Secret | GCP Artifact Registry / Devpi / Cloudsmith / GitLab | `publish-private.yml` | Optional | Private HTTPS upload endpoint, e.g. `https://<region>-python.pkg.dev/<project>/<repo>/` |
| `PRIVATE_PYPI_TOKEN` | Secret | Private Python Registry | `publish-private.yml` | Optional | Registry upload token (or base64 JSON key for GCP Artifact Registry) |
| `PRIVATE_PYPI_USERNAME` | Variable | Private Python Registry | `publish-private.yml` | Optional | Twine username (defaults to `__token__`; set to `_json_key_base64` for GCP SA keys) |

If `PRIVATE_PYPI_URL` or `PRIVATE_PYPI_TOKEN` is unset, `publish-private.yml` skips the upload. The wheel and sdist it built remain available as workflow artifacts for 30 days. For tag pushes `release.yml` attaches its own build of both files to the GitHub Release (see below).

---

## 2. Triggering Private Releases & Dry-Runs

### Validate End-to-End Without Pushing (`dry_run: true`)

Go to **Actions → Publish Private Packages → Run workflow** with `dry_run = true` (default). This runs the Clippy and full test-suite quality gate, runs `python3 -m build` + `twine check`, validates the fail-closed npm manifest guard, compiles TypeScript `.d.ts`/`.js`, and runs `npm pack --dry-run` without pushing artifacts. The Python index guard runs only in the upload step, so a dry run does not check `PRIVATE_PYPI_URL`.

### Publish on Version Tag (`v*.*.*`)

<!-- illustrative -->
```bash
git tag -a v1.12.0 -m "Release v1.12.0"
git push origin v1.12.0
```

Tag pushes automatically:

1. `release.yml` builds and pushes attested multi-arch `linux/amd64,linux/arm64` OCI images with SBOM & SLSA provenance to `ghcr.io/<org>/trajectdb:v1.12.0` and `:latest`.
2. `release.yml` builds `trajectdb-1.12.0-py3-none-any.whl` and `trajectdb-1.12.0.tar.gz` from `sdk/python` with SLSA build provenance, and its last job attaches both files, with their `.sha256` files, to the GitHub Release it creates, next to the binaries and WebAssembly assets. Their checksums are also in the Release's `SHA256SUMS.txt`.
3. `publish-private.yml` builds the same two files from `sdk/python`, keeps them as workflow artifacts and publishes them to `PRIVATE_PYPI_URL` (if it and `PRIVATE_PYPI_TOKEN` are configured). It does not touch the GitHub Release.
4. `publish-private.yml` compiles `sdk/typescript/dist/` and publishes `@future-agi/trajectdb@1.12.0` privately to `https://npm.pkg.github.com` (`access: restricted`).

The wheel and npm versions come from `sdk/python/pyproject.toml` and `sdk/typescript/package.json`, so bump them together with the tag.

`release.yml` creates the GitHub Release in its last job, after the binary, WebAssembly, container and Python SDK jobs, and that job attaches every asset. The two workflows build the wheel and sdist separately, so the files on the Release and in the private registry have the same version but are not guaranteed to be byte-identical. CI runs `scripts/check_workflow_release_assets.py`. It fails if more than one workflow has a step that uses `softprops/action-gh-release` or runs `gh release create`, `gh release upload` or `gh release edit`, or if the job that does so does not list in `needs` a job that runs `python3 -m build` in `sdk/python` and uploads `sdk/python/dist` as an artifact that the Release job downloads. It also fails if no later `softprops/action-gh-release` step in that job has a `files` glob matching a wheel and an sdist in the directory that artifact is downloaded into. Files that a `gh release` command uploads do not count for this check.

---

## 3. Private Registry Installation Commands

### Docker / OCI Container (Private GHCR)

For a private GHCR package, set `GITHUB_USERNAME` to your GitHub login and supply `GH_PAT` (`read:packages`) through your environment:

<!-- illustrative -->
```bash
printf '%s\n' "${GH_PAT:?set a token with read:packages}" |
  docker login ghcr.io --username "${GITHUB_USERNAME:?set GitHub login}" --password-stdin
docker pull "ghcr.io/${IMAGE_OWNER:?set the image owner}/trajectdb:${TRAJECTDB_TAG:?set a release tag}"
```

### Python SDK (`trajectdb` from Private Registry or GitHub Release Wheel)

Use a virtual environment and set `PRIVATE_PYPI_URL` to your authenticated simple index:

<!-- illustrative -->
```bash
python3 -m pip install --index-url "${PRIVATE_PYPI_URL:?set the simple index}" trajectdb==1.12.0
```

Or download a wheel from a release:

<!-- illustrative -->
```bash
gh release download "${TRAJECTDB_TAG:?set a release tag}" -p "trajectdb-*.whl" \
  --repo "${TRAJECTDB_REPO:?set owner/repository}"
python3 -m pip install ./trajectdb-*.whl
```

### TypeScript / Node.js SDK (`@future-agi/trajectdb` from GitHub Packages NPM)

Add the following to your project `.npmrc` (never commit raw tokens):

<!-- illustrative -->
```ini
@future-agi:registry=https://npm.pkg.github.com
//npm.pkg.github.com/:_authToken=${NODE_AUTH_TOKEN}
```

Then install privately:

<!-- illustrative -->
```bash
export NODE_AUTH_TOKEN="<github-pat-with-read-packages>"
npm install @future-agi/trajectdb@1.12.0
```

---

## 4. Automated Live Download & Telemetry Metrics Badges

[`.github/workflows/metrics-badges.yml`](https://github.com/future-agi/trajectdb/blob/main/.github/workflows/metrics-badges.yml) runs daily (`03:17 UTC`), on every published GitHub Release, and via manual `workflow_dispatch`:

- Queries GitHub Releases (`/repos/<owner>/<repo>/releases`) for cumulative binary & wheel (release asset) download counts.
- Queries GitHub Packages API for published container (`ghcr.io`) and private npm (`@future-agi/trajectdb`) versions.
- Queries Docker Hub pull counts when `DOCKERHUB_REPO` / `DOCKERHUB_USERNAME` is configured (authenticating via JWT for private repositories when `DOCKERHUB_TOKEN` is set).
- Writes `tests.svg` by running `scripts/metric_badges.py`, which counts `#[test]` and `#[tokio::test]` attribute lines in `src/` and `tests/`, ignored tests included. This is a count of test attributes in the source, not a test result.
- Renders Future AGI-styled SVGs into `docs/assets/metrics/` (`downloads.svg`, `docker-pulls.svg`, `packages.svg`, `tests.svg`). Only when values change, it commits the badges to the `chore/refresh-metrics-badges` branch and opens or updates a pull request against `main`. The push and the pull request use a GitHub App token (`METRICS_BADGES_APP_ID` and `METRICS_BADGES_APP_PRIVATE_KEY`), because pushes and pull requests made with `GITHUB_TOKEN` start no workflows and such a pull request would never get the CI checks that `main` requires. The commit message does not skip CI. Without the App the workflow fails instead of publishing. Because the workflow renders the badges itself, README metrics stay accurate even on private forks and mirrors where third-party badge services like Shields.io cannot read repository stats.

### Refreshing Brand & Benchmark Visual Assets

All marketing visuals in `docs/assets/` are generated deterministically by [`scripts/generate_brand_assets.py`](https://github.com/future-agi/trajectdb/blob/main/scripts/generate_brand_assets.py). Only `hero-banner.png` (its proof strip) and `benchmark-comparison.png` show benchmark results. They are drawn only from `--bench-json`, a 200x report that git tracks under `benchmarks/` with no uncommitted change, that carries a `provenance` block and whose `public_report_blockers` list is empty, and each of those PNGs records the report's path and sha256 in tEXt chunks. The trace demo GIF, the architecture diagram and the hero's trace frame carry illustrative product figures that no committed report backs; they are labelled as illustrations and draw no ClickHouse comparison. Without `--bench-json` the script exits with status 2, unless `--skip-bench-charts` is given:

<!-- illustrative -->
```bash
# Regenerate the assets drawn without a report (architecture diagram, GIF, badges)
uv run scripts/generate_brand_assets.py --skip-bench-charts

# Draw the hero banner and benchmark charts from a committed 200x report
uv run scripts/generate_brand_assets.py --bench-json benchmarks/prod_200x_suite/results/<YYYYMMDD>/<machine>/report_200x.json --skip-gif
```
