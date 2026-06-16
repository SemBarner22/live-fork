PY := .venv/bin/python

.PHONY: up venv test test-single down logs

up:
	docker compose up -d --build

venv: 
	python3 -m venv .venv && .venv/bin/pip install -q --upgrade pip "psycopg[binary]"

test:
	$(PY) longfork/test_lf_final.py $(ARGS)

test-single:
	$(PY) longfork/test_lf_final.py --single-node $(ARGS)

logs:
	docker compose logs -f

down:
	docker compose down -v
