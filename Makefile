# Commands for development and CI. Every target works from a clean checkout.
GO ?= go
GOLANGCI_LINT_VERSION ?= v2.15.0

TEST_DATABASE_URL ?= postgres://pp:pp@127.0.0.1:55432/postgres?sslmode=disable

.PHONY: build test test-integration lint up down

# A static binary, the same as in the image.
build:
	CGO_ENABLED=0 $(GO) build -o bin/payment-processor ./cmd/payment-processor

# Unit tests; tests that need PostgreSQL are skipped.
test:
	$(GO) test $(GOTESTFLAGS) ./...

# All tests against PostgreSQL from compose.dev.yaml, with the race detector as in CI.
test-integration:
	docker compose -f compose.dev.yaml up -d --wait db
	PP_TEST_DATABASE_URL='$(TEST_DATABASE_URL)' PP_TEST_REQUIRE_DB=1 $(GO) test -race -count=1 $(GOTESTFLAGS) ./...

lint:
	$(GO) run github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(GOLANGCI_LINT_VERSION) run ./...

# Uses .env and the operator's secrets; migrations run on start.
up:
	docker compose up --build

down:
	docker compose down
