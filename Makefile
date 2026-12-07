.PHONY: build run generate generate-api generate-grpc migrate migrate-down migrate-status test test-integration lint
.PHONY: docker-build docker-run docker-stop

build:
	go build -o bin/trip-service ./cmd/service

run: build
	set -a; \
	. ./.env.example && \
	. ./.env && \
	exec ./bin/trip-service

generate: generate-api generate-grpc
	go generate ./internal/...

generate-api:
	mkdir -p internal/generated
	go tool oapi-codegen -config oapi-codegen.yaml contracts/openapi/trip-service.openapi.yaml

generate-grpc:
	mkdir -p internal/generated bin
	go build -o bin/protoc-gen-go google.golang.org/protobuf/cmd/protoc-gen-go
	go build -o bin/protoc-gen-go-grpc google.golang.org/grpc/cmd/protoc-gen-go-grpc
	protoc \
		--plugin=protoc-gen-go="$(CURDIR)/bin/protoc-gen-go" \
		--plugin=protoc-gen-go-grpc="$(CURDIR)/bin/protoc-gen-go-grpc" \
		--go_out=internal/generated --go_opt=paths=source_relative \
		--go_opt=Mpush/v1/push.proto=github.com/Penlk/avito-labs/internal/generated/push/v1 \
		--go-grpc_out=internal/generated --go-grpc_opt=paths=source_relative \
		--go-grpc_opt=Mpush/v1/push.proto=github.com/Penlk/avito-labs/internal/generated/push/v1 \
		-I contracts/proto \
		contracts/proto/trip/v1/trip_service.proto contracts/proto/push/v1/push.proto

migrate:
	. ./.env && \
	GOOSE_DRIVER=postgres GOOSE_DBSTRING="$$DATABASE_URL" \
	go tool goose -env=none -dir migrations up

migrate-down:
	. ./.env && \
	GOOSE_DRIVER=postgres GOOSE_DBSTRING="$$DATABASE_URL" \
	go tool goose -env=none -dir migrations down

migrate-status:
	. ./.env && \
	GOOSE_DRIVER=postgres GOOSE_DBSTRING="$$DATABASE_URL" \
	go tool goose -env=none -dir migrations status

test:
	go test -race -count=2 -coverprofile=coverage.out ./...
	go tool cover -func=coverage.out

test-integration:
	set -a; . ./.env.example && . ./.env && \
	go test -race -count=2 -tags=integration ./internal/repository/... ./internal/gateway/push/... ./internal/infra/kafka/...

lint:
	golangci-lint run ./...

docker-build:
	docker build -f deploy/Dockerfile -t trip-service:lab1 .

docker-run:
	docker run --rm --name trip-service --network host --stop-timeout 15 \
		--env-file .env.example --env-file .env trip-service:lab1

docker-stop:
	docker stop trip-service
