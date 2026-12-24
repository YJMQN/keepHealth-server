.PHONY: run build test test-integration vet db-up db-down clean

run:
	go run ./cmd/server

build:
	go build -o bin/keepHealth-server ./cmd/server

test:
	go test ./... -count=1

test-integration:
	go test -tags=integration ./... -count=1 -v

vet:
	go vet ./...

db-up:
	cd deploy && docker compose up -d postgres

db-down:
	cd deploy && docker compose down

clean:
	rm -rf bin
