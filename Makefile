COMPAT_DIR := tests/compat

.PHONY: compat-up compat-down oracle-venv

compat-up:
	docker compose -f $(COMPAT_DIR)/docker-compose.yml up -d --wait

compat-down:
	docker compose -f $(COMPAT_DIR)/docker-compose.yml down -v

oracle-venv:
	test -d $(COMPAT_DIR)/oracle/venv || uv venv $(COMPAT_DIR)/oracle/venv
	uv pip install --python $(COMPAT_DIR)/oracle/venv/bin/python -r $(COMPAT_DIR)/oracle/requirements.txt
