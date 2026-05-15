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
	$(COMPOSE) -f $(COMPOSE_FILE) build engine-local

# ---------------------------------------------
# Runtime
# ---------------------------------------------

.PHONY: up-detached
up-detached:
	$(COMPOSE) -f $(COMPOSE_FILE) up -d

.PHONY: down
down:
	$(COMPOSE) -f $(COMPOSE_FILE) down -v

# ---------------------------------------------
# Cleanup
# ---------------------------------------------

.PHONY: clean
clean: down
	$(COMPOSE) -f $(COMPOSE_FILE) rm -fsv || true
