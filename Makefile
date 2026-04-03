setup:
	python -m venv .venv && . .venv/bin/activate && pip install -r requirements.txt

test:
	pytest -q

lint:
	ruff check src tests

package:
	mkdir -p dist
	zip -r dist/banking-realtime-risk-platform.zip src airflow lambda infra conf docs expectations scripts tests README.md requirements.txt pyproject.toml Jenkinsfile Makefile
