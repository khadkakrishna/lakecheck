# Contributing

```bash
python -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"
pytest                          # pure-Python tests, no Spark
pip install -e ".[integration]" && pytest tests/integration   # needs Java; ~2 min
ruff check .
python -m build && twine check dist/*
```

- Branch from `main`, keep PRs focused, add tests, and update `CHANGELOG.md`.
- Bump `__version__` in `src/lakecheck/__init__.py` (the single source of the version) when releasing, then tag `vX.Y.Z`.
