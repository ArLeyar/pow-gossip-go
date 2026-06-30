.PHONY: build run test race lint cluster vet fmt clean all

N    ?= 3
DIFF ?= 4
PORT ?= 9001

build:
	go build -o bin/vault ./cmd/node

run: build
	./bin/vault -port $(PORT)

test:
	go test ./...

race:
	go test -race ./...

lint:
	golangci-lint run

cluster:
	./scripts/cluster.sh $(N) $(DIFF)

vet:
	go vet ./...

fmt:
	go fmt ./...

clean:
	rm -rf bin logs

all: fmt vet race build
