.PHONY: setup lint typecheck test demo clean bundle-validate tf-validate

UV ?= uv

setup:
	$(UV) sync --extra dev

lint:
	$(UV) run ruff check src tests pipelines orchestration
	$(UV) run ruff format --check src tests pipelines orchestration

format:
	$(UV) run ruff check --fix src tests pipelines orchestration
	$(UV) run ruff format src tests pipelines orchestration

typecheck:
	$(UV) run mypy src

test:
	$(UV) run pytest

demo:
	$(UV) run sentinel run-all --seed 42 --output-dir ./data/lakehouse

triage:
	$(UV) run sentinel triage --base-path ./data/lakehouse

bundle-validate:
	databricks bundle validate -t dev

tf-validate:
	cd infra/terraform && terraform init -backend=false && terraform validate

clean:
	rm -rf data/ spark-warehouse/ metastore_db/ derby.log .pytest_cache .mypy_cache .ruff_cache
