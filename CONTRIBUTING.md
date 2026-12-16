# Contributing

Keep RESOURCERA a standalone resource-intelligence library. Add tests and documentation
for user-visible behavior, report unavailable measurements honestly, and do not commit
credentials or local environments.

Documentation and diagrams should explain public capabilities, interfaces, operational
limits, and failure behavior without publishing unnecessary implementation blueprints.
Keep integration and troubleshooting guidance useful. Ask maintainers privately about
potentially sensitive design details; editing documentation does not make public source
code, previous releases, or Git history confidential.

Use Python 3.12 or later and uv 0.13.16, matching CI and Read the Docs:

```shell
uv sync --locked --all-groups
uv lock --check
uv run --locked ruff check .
uv run --locked ruff format --check .
uv run --locked pyrefly check
uv run --locked pytest --cov=resourcera --cov-branch
uv run --locked --group docs zensical build --strict
uv run --locked python scripts/check_site_links.py
uv audit --locked --preview-features audit-command
node scripts/render-diagrams.mjs --check
```

Keep `uv.lock` with dependency changes. When updating uv, keep the CI, Read the
Docs, and `uv_build` pins in sync. When updating Ruff, update its pre-commit
revision and the lockfile with it. Dependabot proposes updates for uv packages,
GitHub Actions, and pre-commit hooks.

The diagram check uses Node.js 24 in CI but does not require the renderer to be installed.
For regeneration, install `@mermaid-js/mermaid-cli@12.2.0` globally with
`npm install --global --ignore-scripts @mermaid-js/mermaid-cli@12.2.0`, and set
`PUPPETEER_EXECUTABLE_PATH` to an existing Chromium or Edge executable. Run
`node scripts/render-diagrams.mjs` and commit the sources, rendered images, and
manifest together. Never install vendor SDKs or hardware drivers from library code.

## Required checks for `main`

Maintainers should protect `main` with a GitHub branch ruleset or branch
protection rule that requires a pull request and successful checks from the `CI`
workflow before merge. Select `quality`, `dependency-audit`, `core-only`,
`nvidia-extra`, `lowest-direct`, `docs-and-diagrams`, and `package`, plus all
twelve matrix checks named `Python <version> on <runner>`: versions `3.12`, `3.13`,
`3.14`, and `3.15` on `ubuntu-latest`, `windows-latest`, and `macos-latest`.
Revisit the required check names whenever the matrix or jobs change.

The dependency audit uses OSV to check the locked dependency graph, including
optional extras and development groups. A finding or audit error blocks the
check; investigate and resolve it rather than bypassing the required check.
Maintainers can also enable Dependabot alerts and security updates in repository
settings for monitoring between CI runs.

Report security issues privately as described in [SECURITY.md](SECURITY.md).
