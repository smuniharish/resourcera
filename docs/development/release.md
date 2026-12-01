# Release checklist

1. Review the changelog, supported Python and dependency ranges, platform
   limitations, and package-name availability. A lookup does not reserve a name.
   Repeat the [dependency license review](dependency-licenses.md) when
   dependencies change.
2. Run the full lint, type, branch-coverage, documentation, examples, diagram,
   lockfile, and cross-platform CI checks.
3. Build the wheel and source distribution and inspect their contents and metadata:

   ```shell
   uv build
   uv run --locked --no-default-groups --group package twine check "dist/*.whl" "dist/*.tar.gz"
   uv run --locked --no-default-groups --group package python scripts/check_distributions.py "dist/*.whl" "dist/*.tar.gz"
   ```

   The script also checks that the wheel `METADATA` and sdist `PKG-INFO` name,
   version, Python requirement, license and author match `pyproject.toml`.
   Then install each artifact independently into a fresh Python 3.12
   environment, outside the source checkout, and validate the installed package
   (metadata, version, import, `py.typed`, absence of optional SDKs, `pip check`):

   ```shell
   python -I scripts/check_distributions.py --installed
   ```

   CI does this for both the wheel and the sdist. Keep only the intended release
   artifacts in `dist/` before upload.
4. Verify core-only installation, the NVIDIA extra independently, and supported
   combinations without requiring hardware.
5. After maintainer approval, upload the reviewed artifacts manually with
   `uv run --locked --no-default-groups --group package twine upload "dist/*"`.
   Create the GitHub release manually and verify the version and release notes.
   No workflow in this repository publishes a distribution.
