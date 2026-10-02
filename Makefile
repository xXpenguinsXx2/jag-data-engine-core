# ---------------------------------------------
# Config
# ---------------------------------------------

COMPOSE := docker compose
COMPOSE_FILE := docker-compose.yml

# ---------------------------------------------
# Build targets
# ---------------------------------------------

.PHONY: build-all
build-all:
	$(COMPOSE) -f $(COMPOSE_FILE) build

.PHONY: build-test
build-test:
	$(COMPOSE) -f $(COMPOSE_FILE) build engine gui

.PHONY: build-postgresql
build-postgresql:
	$(COMPOSE) -f $(COMPOSE_FILE) build postgres
	$(COMPOSE) -f $(COMPOSE_FILE) up -d postgres

# ---------------------------------------------
# Runtime
# ---------------------------------------------

.PHONY: up-detached
up-detached:
	$(COMPOSE) -f $(COMPOSE_FILE) up -d --no-deps engine gui
	@echo "Waiting for Streamlit app to start..."
	@powershell -Command "Start-Sleep -Seconds 3"
	@echo "Opening http://localhost:8501 in browser..."
	@powershell -Command "Start-Process 'http://localhost:8501'"

.PHONY: up-postgresql
up-postgresql:
	$(COMPOSE) -f $(COMPOSE_FILE) up -d postgres

.PHONY: build-postgresql
build-postgresql:
	$(COMPOSE) -f $(COMPOSE_FILE) build postgres
	$(COMPOSE) -f $(COMPOSE_FILE) up -d postgres

.PHONY: down
down:
	$(COMPOSE) -f $(COMPOSE_FILE) down

# ---------------------------------------------
# Cleanup
# ---------------------------------------------

.PHONY: clean
clean: down
	$(COMPOSE) -f $(COMPOSE_FILE) rm -fsv || true
	docker rmi -f data-engine:latest data-engine-tester:latest data-engine-postgres:latest || true
	@echo "Cleaned up containers and images."

.PHONY: rebuild-test
rebuild-test: down build-test up-detached

# -------------------------------------------------
# PostgreSQL helpers
# -------------------------------------------------

.PHONY: psql
psql:
	@echo "Connecting to PostgreSQL..."
	$(COMPOSE) -f $(COMPOSE_FILE) exec postgres psql -U testuser -d testdb

.PHONY: postgres-logs
postgres-logs:
	$(COMPOSE) -f $(COMPOSE_FILE) logs -f postgres
