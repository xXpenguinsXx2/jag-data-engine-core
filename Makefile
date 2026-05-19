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
	$(COMPOSE) -f $(COMPOSE_FILE) build engine

# ---------------------------------------------
# Runtime
# ---------------------------------------------

.PHONY: up-detached
up-detached:
	$(COMPOSE) -f $(COMPOSE_FILE) up -d
	@echo "Waiting for Streamlit app to start..."
	@powershell -Command "Start-Sleep -Seconds 3"
	@echo "Opening http://localhost:8501 in browser..."
	@powershell -Command "Start-Process 'http://localhost:8501'"

.PHONY: down
down:
	$(COMPOSE) -f $(COMPOSE_FILE) down -v

# ---------------------------------------------
# Cleanup
# ---------------------------------------------

.PHONY: clean
clean: down
	$(COMPOSE) -f $(COMPOSE_FILE) rm -fsv || true
	docker rmi -f data-engine:latest data-engine-tester:latest || true
	@echo "Cleaned up containers and images."

.PHONY: rebuild-test
rebuild-test: clean build-test up-detached
