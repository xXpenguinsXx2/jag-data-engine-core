# ---------------------------------------------
# Config
# ---------------------------------------------

COMPOSE := docker compose
COMPOSE_FILE := docker-compose.yml

# ---------------------------------------------
# Build targets
# ---------------------------------------------

.PHONY: build
build:
	$(COMPOSE) -f $(COMPOSE_FILE) build

.PHONY: build-engine
build-engine:
	$(COMPOSE) -f $(COMPOSE_FILE) build engine-local engine-gcs

.PHONY: build-test
build-test:
	$(COMPOSE) -f $(COMPOSE_FILE) build

# ---------------------------------------------
# Runtime
# ---------------------------------------------

.PHONY: up
up:
	$(COMPOSE) -f $(COMPOSE_FILE) up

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
