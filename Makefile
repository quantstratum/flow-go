.PHONY: fmt fmt-check vet build test pre-push

fmt:
	gofmt -s -w .

fmt-check:
	@out="$$(gofmt -s -l .)"; \
	if [ -n "$$out" ]; then \
		echo "Unformatted Go files:"; \
		echo "$$out"; \
		exit 1; \
	fi

vet:
	go vet ./...
	go mod tidy -diff

build:
	go build ./...

test:
	go test -race -count=1 ./...

pre-push: fmt-check vet build test
