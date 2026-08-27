.PHONY: build test test-race test-integration up down migrate smoke

build:
	mkdir -p bin
	go build -trimpath -o bin/bookshelf-api ./cmd/bookshelf-api
	go build -trimpath -o bin/outbox-relay ./cmd/outbox-relay
	go build -trimpath -o bin/bookshelf-migrate ./cmd/bookshelf-migrate

test:
	go test -count=1 ./...

test-race:
	go test -race -count=1 ./...

test-integration:
	@if [ -d test/integration ]; then go test -tags=integration -count=1 ./test/integration/...; else echo "Task 10 integration tests not present; skipping"; fi

up:
	docker compose -f deploy/compose.yaml up --build -d

down:
	docker compose -f deploy/compose.yaml down

migrate:
	go run ./cmd/bookshelf-migrate

smoke:
	@if [ -x scripts/smoke.sh ]; then scripts/smoke.sh; else echo "Task 10 smoke script not present; skipping"; fi
