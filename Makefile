.PHONY: setup lint fmt typecheck test lock check

setup:
	uv sync --all-groups

lint:
	uv run ruff check . && uv run ruff format --check .

fmt:
	uv run ruff format . && uv run ruff check --fix .

typecheck:
	uv run --locked ty check

test:
	uv run pytest -q

lock:
	uv lock --check

check: lint typecheck test lock
