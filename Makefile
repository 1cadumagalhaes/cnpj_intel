.PHONY: setup lint fmt typecheck test lock check lab-preflight lab-up lab-down lab-smoke lab-status lab-sync-dags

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

lab-preflight:
	uv run cnpj-lab preflight

lab-up:
	uv run cnpj-lab up

lab-down:
	uv run cnpj-lab down

lab-smoke:
	uv run cnpj-lab smoke

lab-status:
	uv run cnpj-lab status

lab-sync-dags:
	uv run cnpj-lab sync-dags
