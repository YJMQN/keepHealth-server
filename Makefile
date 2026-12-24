.PHONY: run build test vet clean

run:
	go run ./cmd/server

build:
	go build -o bin/keepHealth-server ./cmd/server

test:
	go test ./... -count=1

vet:
	go vet ./...

clean:
	rm -rf bin data
