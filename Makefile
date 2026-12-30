# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
.PHONY: help install install-uv check-license lint typecheck \
        test test-integration test-integration-setup test-integration-exec test-integration-cleanup test-integration-rebuild \
        test-s3 test-adls test-gcs test-verification test-coverage coverage-report test test-notebook\
        docs-serve docs-build notebook notebook-infra \
        clean

.DEFAULT_GOAL := help
# ========================
# Configuration Variables
# ========================

PYTHON ?=  # Override with e.g. PYTHON=3.11 to use specific Python version
PYTEST_ARGS ?= -v -x  # Override with e.g. PYTEST_ARGS="-vv --tb=short"
COVERAGE ?= 0      # Set COVERAGE=1 to enable coverage: make test COVERAGE=1
COVERAGE_FAIL_UNDER ?= 85  # Minimum coverage % to pass: make coverage-report COVERAGE_FAIL_UNDER=70
KEEP_COMPOSE ?= 0  # Set KEEP_COMPOSE=1 to keep containers after integration tests
ICEBERG_VERIFICATION_REF ?= 92e62c0a598741372a258c7b0c03f7960ea33c43  # apache/iceberg-verification commit
ICEBERG_VERIFICATION_DIR ?= .iceberg-verification

# Set Python argument for uv commands if PYTHON is specified
ifneq ($(PYTHON),)
  PYTHON_ARG = --python $(PYTHON)
else
  PYTHON_ARG =
endif

ifeq ($(COVERAGE),1)
  TEST_CMD = python -m coverage run --parallel-mode --source=pyiceberg -m
else
  TEST_CMD = python -m
endif
TEST_RUNNER = uv run $(PYTHON_ARG) $(TEST_CMD)

ifeq ($(KEEP_COMPOSE),1)
  CLEANUP_COMMAND = echo "Keeping containers running for debugging (KEEP_COMPOSE=1)"
else
  CLEANUP_COMMAND = docker compose -f dev/docker-compose-integration.yml down -v --remove-orphans --timeout 0 2>/dev/null || true
endif

# ============
# Help Section
# ============

##@ General

help: ## Display this help message
	@awk 'BEGIN {FS = ":.*##"; printf "\nUsage:\n  make \033[36m<target>\033[0m\n"} /^[a-zA-Z_-]+:.*?##/ { printf "  \033[36m%-25s\033[0m %s\n", $$1, $$2 } /^##@/ { printf "\n\033[1m%s\033[0m\n", substr($$0, 5) } ' $(MAKEFILE_LIST)

# ==================
# Installation Tasks
# ==================

##@ Setup

install-uv: ## Ensure uv is installed
	@if ! command -v uv > /dev/null 2>&1; then \
		echo "uv not found. Installing..."; \
		curl -LsSf https://astral.sh/uv/install.sh | sh; \
	else \
		echo "uv is already installed."; \
	fi

install: install-uv ## Install uv, dependencies, and pre-commit hooks
	uv sync $(PYTHON_ARG) --all-extras
	@# Reinstall pyiceberg if Cython extensions (.so) are missing after `make clean` (see #2869)
	@if ! find pyiceberg -name "*.so" 2>/dev/null | grep -q .; then \
		echo "Cython extensions not found, reinstalling pyiceberg..."; \
		uv sync $(PYTHON_ARG) --all-extras --reinstall-package pyiceberg; \
	fi
	@# Install pre-commit hooks (skipped outside git repo, e.g. release tarballs)
	@if [ -d .git ]; then \
		uv run $(PYTHON_ARG) prek install; \
	fi

# ===============
# Code Validation
# ===============

##@ Quality

check-license: ## Check license headers
	./dev/check-license

lint: ## Run code linters via prek (pre-commit hooks)
	uv run $(PYTHON_ARG) prek run -a

typecheck: ## Run the ty type checker
	uv run $(PYTHON_ARG) ty check

# ===============
# Testing Section
# ===============

##@ Testing

test: ## Run all unit tests (excluding integration)
	$(TEST_RUNNER) pytest tests/ -m unit --ignore=tests/integration $(PYTEST_ARGS)

test-integration: test-integration-setup test-integration-exec test-integration-cleanup ## Run integration tests

test-integration-setup: ## Start Docker services for integration tests
	uv sync $(PYTHON_ARG) --inexact --all-extras --no-extra hive-kerberos
	docker compose -f dev/docker-compose-integration.yml kill
	docker compose -f dev/docker-compose-integration.yml rm -f
	docker compose -f dev/docker-compose-integration.yml up -d --build --wait
	uv run $(PYTHON_ARG) --all-extras --no-extra hive-kerberos python dev/provision.py

test-integration-exec: ## Run integration tests (excluding provision)
	uv run $(PYTHON_ARG) --all-extras --no-extra hive-kerberos $(TEST_CMD) pytest tests/ -m integration $(PYTEST_ARGS)

test-integration-cleanup: ## Clean up integration test environment
	@if [ "${KEEP_COMPOSE}" != "1" ]; then \
		echo "Cleaning up Docker containers..."; \
	fi
	$(CLEANUP_COMMAND)

test-integration-rebuild: ## Rebuild integration Docker services from scratch
	docker compose -f dev/docker-compose-integration.yml kill
	docker compose -f dev/docker-compose-integration.yml rm -f
	docker compose -f dev/docker-compose-integration.yml build --no-cache

test-s3: ## Run tests in tests/io/ marked with @pytest.mark.s3
	sh ./dev/run-s3.sh
	uv run $(PYTHON_ARG) --extra s3fs --extra pyarrow $(TEST_CMD) pytest tests/io/ -m s3 $(PYTEST_ARGS)

test-adls: ## Run tests in tests/io/ marked with @pytest.mark.adls
	sh ./dev/run-azurite.sh
	uv run $(PYTHON_ARG) --extra adlfs --extra pyarrow $(TEST_CMD) pytest tests/io/ -m adls $(PYTEST_ARGS)

test-gcs: ## Run tests in tests/io/ marked with @pytest.mark.gcs
	sh ./dev/run-gcs-server.sh
	# gcsfs 2026.6.0 sends HNS/Zonal bucket detection to endpoint_url.
	# fake-gcs-server does not support that API, so repeated detection retries
	# make GCS sanity tests take close to an hour. Disable it here.
	# Workaround documented by gcsfs:
	# https://github.com/fsspec/gcsfs/blob/2026.6.0/docs/source/hns_buckets.rst#L99-L101
	GCSFS_EXPERIMENTAL_ZB_HNS_SUPPORT=false uv run $(PYTHON_ARG) --extra gcsfs --extra pyarrow $(TEST_CMD) pytest tests/io/ -m gcs $(PYTEST_ARGS)

test-verification: ## Run the apache/iceberg-verification fixtures at ICEBERG_VERIFICATION_REF
	@if [ "$$(git -C $(ICEBERG_VERIFICATION_DIR) rev-parse HEAD 2>/dev/null)" != "$(strip $(ICEBERG_VERIFICATION_REF))" ]; then \
		git init -q $(ICEBERG_VERIFICATION_DIR) && \
		git -C $(ICEBERG_VERIFICATION_DIR) fetch -q --depth 1 https://github.com/apache/iceberg-verification.git $(ICEBERG_VERIFICATION_REF) && \
		git -C $(ICEBERG_VERIFICATION_DIR) checkout -q --detach FETCH_HEAD; \
	fi
	ICEBERG_VERIFICATION_DIR=$(abspath $(ICEBERG_VERIFICATION_DIR)) $(TEST_RUNNER) pytest tests/test_verification_types.py tests/test_verification_v2_simple_append.py $(PYTEST_ARGS)

test-coverage: ## Run all tests with coverage and report
	$(MAKE) COVERAGE=1 test test-integration test-s3 test-adls test-gcs
	$(MAKE) coverage-report

coverage-report: ## Combine and report coverage
	uv run $(PYTHON_ARG) --only-group coverage coverage combine
	uv run $(PYTHON_ARG) --only-group coverage coverage report -m --fail-under=$(COVERAGE_FAIL_UNDER)
	uv run $(PYTHON_ARG) --only-group coverage coverage html
	uv run $(PYTHON_ARG) --only-group coverage coverage xml

test-notebook: ## Run notebook tests (pyiceberg_example and spark_integration_example) via papermill
	$(TEST_RUNNER) pytest tests/notebooks/test_pyiceberg_example.py tests/notebooks/test_spark_integration_example.py -m notebook $(PYTEST_ARGS)

# ================
# Documentation
# ================

##@ Documentation

docs-serve: ## Serve local docs preview (hot reload)
	uv run $(PYTHON_ARG) --no-default-groups --group docs properdocs serve -f mkdocs/mkdocs.yml --livereload

docs-build: ## Build the static documentation site
	uv run $(PYTHON_ARG) --no-default-groups --group docs properdocs build -f mkdocs/mkdocs.yml --strict

# ========================
# Experimentation
# ========================

##@ Experimentation

notebook: ## Launch notebook for experimentation
	uv run $(PYTHON_ARG) --all-extras --group notebook jupyter lab --notebook-dir=notebooks

notebook-infra: test-integration-setup ## Launch notebook with integration test infra (Spark, Iceberg Rest Catalog, object storage, etc.)
	uv run $(PYTHON_ARG) --all-extras --group notebook jupyter lab --notebook-dir=notebooks

# ===================
# Project Maintenance
# ===================

##@ Maintenance

clean: ## Remove build artifacts and caches
	@echo "Cleaning up Cython and Python cached files..."
	@rm -rf build dist *.egg-info .venv
	@find . -name "*.so" -exec echo Deleting {} \; -delete
	@find . -name "*.pyc" -exec echo Deleting {} \; -delete
	@find . -name "__pycache__" -exec echo Deleting {} \; -exec rm -rf {} +
	@find . -name "*.pyd" -exec echo Deleting {} \; -delete
	@find . -name "*.pyo" -exec echo Deleting {} \; -delete
	@echo "Cleaning up Jupyter notebook checkpoints..."
	@find . -name ".ipynb_checkpoints" -exec echo Deleting {} \; -exec rm -rf {} +
	@echo "Cleaning up coverage files..."
	@rm -rf .coverage .coverage.* htmlcov/ coverage.xml
	@echo "Cleanup complete."
