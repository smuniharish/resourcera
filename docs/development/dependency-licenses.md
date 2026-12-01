# Dependency license review

RESOURCERA is licensed under Apache-2.0. Its runtime dependencies and the
optional NVIDIA extra use permissive licenses:

| Dependency | Scope | License |
|---|---|---|
| `psutil` | runtime | BSD-3-Clause |
| `anyio` | runtime | MIT |
| `pydantic`, `pydantic-core` | runtime | MIT |
| `refresh-engine` | runtime | Apache-2.0 |
| `nvidia-ml-py` | `nvidia` extra | BSD (as declared in package metadata) |

Development, documentation and packaging tools are installed through
dependency groups only. They are not dependencies of the published wheel and
are not redistributed with it.

## Docutils

Docutils has mixed licensing and reaches the lockfile only through
`twine` → `readme-renderer` in the `package` dependency group. It is used to
validate README rendering before manual uploads.

Review of Docutils 0.23 (`COPYING.rst` and the installed wheel's file list):

- Most of Docutils is dedicated to the public domain.
- `docutils/utils/smartquotes.py`, `docutils/utils/math/latex2mathml.py`,
  `docutils/utils/math/math2html.py`,
  `docutils/writers/html5_polyglot/math.css` and the command-line entry points
  are BSD-2-Clause or BSD-3-Clause.
- The only GPL-3.0-or-later component, `tools/editors/emacs/rst.el`, is not
  included in the Docutils wheel. The wheel ships only the GPL license text.

The installed Docutils code is therefore public-domain or BSD-licensed. It is
used only as a local maintainer tool and is not distributed with RESOURCERA.

This is a technical review, not legal advice. Repeat it when Docutils or the
packaging toolchain changes.
