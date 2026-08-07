# Releasing

What to do, in order, to cut a release. Most of it is automated; this page
exists for the parts that are judgement and the parts that are easy to forget.

## What a version number means here

Semantic versioning is only meaningful once "public API" is defined. For this
project it is:

- the ports in `crawler.core.interfaces`,
- the models in `crawler.core.models`,
- the `CRAWLER_*` configuration variables and their defaults,
- the CLI commands, their flags, and their exit codes,
- the `/health`, `/ready`, and `/metrics` surfaces, including metric names.

Log message text is **not** part of it, and neither are the internals of any
adapter. A breaking change to anything in the list is a major release; a new
capability that leaves all of it intact is a minor one.

## Before tagging

Everything here is checked by CI on every push, so a green `main` has already
satisfied the first five. They are listed anyway because a release is the one
time it is worth confirming rather than assuming.

- [ ] `uv run ruff format --check src tests scripts`
- [ ] `uv run ruff check src tests scripts`
- [ ] `uv run mypy`
- [ ] `uv run pytest`
- [ ] `uv run python scripts/check_docs.py`
- [ ] `docker build -t distributed-web-crawler:test .` succeeds
- [ ] `docker compose up --build` reaches a healthy node that fetches pages
- [ ] `uv run python scripts/run_benchmarks.py` completes, and no figure has
      moved by an order of magnitude without an explanation in the changelog

Then the parts a machine cannot judge:

- [ ] **`CHANGELOG.md` has an entry for this version** with a real date, and
      the `[Unreleased]` section is empty or carries only what is genuinely
      unreleased.
- [ ] **`src/crawler/__init__.py` declares the version being released.** It is
      the single source — `pyproject.toml` reads it — and `check_docs.py`
      fails if it disagrees with the changelog's latest entry.
- [ ] **`docs/CURRENT_PROJECT_STATE.md` describes the release**, not the
      milestone before it. Its counts are checked mechanically; its prose is
      not.
- [ ] **At most one `docs/SESSION_HANDOFF_M<n>.md` exists**, and none if
      development has stopped — handoffs are a development artefact and are
      not part of a published release.
- [ ] **The README's quick start was run on a clean checkout**, by someone
      following it literally rather than from memory. This catches more real
      problems than any other item on this page.

## Cutting the release

```sh
# 1. The version, in the one place it lives.
$EDITOR src/crawler/__init__.py

# 2. The changelog entry, with today's date.
$EDITOR CHANGELOG.md

# 3. Confirm the two agree and everything else still holds.
uv run python scripts/check_docs.py
uv run pytest

# 4. Commit, tag, push.
git commit -am "release: 1.2.3"
git tag -a v1.2.3 -m "1.2.3"
git push origin main --follow-tags
```

## Publishing the image

The container is built and smoke-tested by CI on every push but is not
published anywhere — this project has no registry. To build one by hand with
the labels populated:

```sh
docker build \
  --build-arg VERSION="$(git describe --tags --always)" \
  --build-arg VCS_REF="$(git rev-parse --short HEAD)" \
  --build-arg BUILD_DATE="$(date -u +%Y-%m-%dT%H:%M:%SZ)" \
  -t distributed-web-crawler:1.2.3 .
```

The build is reproducible in the sense that matters: the base images are
pinned to a patch tag, uv is pinned to a version, and `uv sync --frozen`
installs exactly what `uv.lock` records or fails. Two builds of one commit
install identical dependencies. They are not bit-identical images — timestamps
and layer metadata differ — and making them so would mean pinning base images
by digest and setting `SOURCE_DATE_EPOCH`, which is worth doing the day
someone needs to verify a build they did not run.

## Licensing

The project is MIT licensed. Two things to confirm when dependencies change:

- [ ] **Every runtime dependency is permissively licensed.** Today: `aiohttp`
      (Apache-2.0), `beautifulsoup4` (MIT), `redis` (MIT). A copyleft runtime
      dependency would change what downstream users may do and is a decision,
      not a bump.
- [ ] **Development dependencies are not distributed** and so do not
      constrain the licence. They are excluded from the image by
      `uv sync --no-dev`.

`uv tree` lists the full dependency graph, transitive included.

## After releasing

- [ ] Open `[Unreleased]` in the changelog for the next cycle.
- [ ] If the release changed anything an operator sets or reads, say so at the
      top of the entry rather than leaving it to be discovered.
