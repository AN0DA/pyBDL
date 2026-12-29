.PHONY: lint mypy test benchmark docs

all: lint mypy test

lint:
	uv run ruff format pybdl/ tests/ \
	&& uv run ruff check --fix --show-fixes pybdl/ tests/ \
	&& uv run bandit -c pyproject.toml -r pybdl/

mypy:
	uv run mypy pybdl/ tests/

test:
	uv run pytest --cov --cov-report term-missing:skip-covered

benchmark:
	uv run --no-sync python benchmarks/run.py --memory $(BENCHMARK_ARGS)

docs:
	uv run --group docs mkdocs build --strict
