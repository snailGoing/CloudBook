.PHONY: build test test-identity test-race test-integration up down migrate smoke

build:
	mkdir -p bin
	go build -trimpath -o bin/bookshelf-api ./cmd/bookshelf-api
	go build -trimpath -o bin/outbox-relay ./cmd/outbox-relay
	go build -trimpath -o bin/bookshelf-migrate ./cmd/bookshelf-migrate

test: test-identity
	go test -count=1 ./...
	node --test scripts/demo_sync.test.mjs scripts/load_helpers.test.mjs

test-identity:
	bash scripts/check-repository-identity.sh

test-race:
	go test -race -count=1 ./...

test-integration:
	go test -tags=integration -count=1 ./tests/integration/...

up:
	docker compose -f deploy/compose.yaml up --build -d

down:
	docker compose -f deploy/compose.yaml down

migrate:
	go run ./cmd/bookshelf-migrate

smoke:
	scripts/smoke.sh
