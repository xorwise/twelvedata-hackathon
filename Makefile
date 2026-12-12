export GOCACHE ?= $(CURDIR)/.cache/go-build
export GOLANGCI_LINT_CACHE ?= $(CURDIR)/.cache/golangci-lint

IMAGE ?= twelvedata-hackathon:local
ARCH ?= amd64
PORT ?= 8080
PUBLIC ?= .cache/official/evals

.PHONY: help build run check race lint feed probe smoke linux image container marketlab demo verify demo-check ui-setup ui ui-scale public live-check stress bench crash universe hot streambench soak studies storagebench official

help:
	@printf '%s\n' 'Latch · local commands' \
	  '  make demo       Try the workspace on a synthetic exchange, no key needed' \
	  '  make run        Persistent server, live with TWELVE_DATA_API_KEY_FILE' \
	  '  make verify     Go checks, HTTP demo, independent indicators and crash recovery' \
	  '  make public     Official + extended cases against local fixtures (downloads pinned test files)' \
	  '  make live-check Same cases using a real key and provider credits' \
	  '  make ui-setup   Install Playwright and Chromium for the optional UI tests' \
	  '  make ui         Exercise the demo in Chromium at four viewport sizes' \
	  '  make ui-scale   Verify paging and isolation with 3,001 rules' \
	  '  make race lint  Race detector and golangci-lint' \
	  '  make stress     Local synthetic load and restart checks'

build:
	go build -buildvcs=false -o bin/server ./cmd/server

run: build
	PORT=$(PORT) ./bin/server

marketlab:
	go build -buildvcs=false -o bin/marketlab ./cmd/marketlab

demo: build
	PORT=$(PORT) ./bin/server demo

verify: check smoke demo-check studies crash
	@echo 'PASS: offline checks, HTTP demo, indicators and recovery. No provider credits used.'

demo-check: build
	python3 -B scripts/check_demo.py

ui-setup:
	npm install --no-audit --no-fund --prefix .cache/browser playwright@1.59.1
	.cache/browser/node_modules/.bin/playwright install chromium

ui ui-scale: build
	@NODE_PATH="$(CURDIR)/.cache/browser/node_modules:$${NODE_PATH:-}" node -e 'require.resolve("playwright")' 2>/dev/null || { echo 'Run make ui-setup first (Node.js and npm required).'; exit 1; }
	NODE_PATH="$(CURDIR)/.cache/browser/node_modules:$${NODE_PATH:-}" python3 -B scripts/check_demo.py --$@

official:
	python3 -B scripts/official.py "$(PUBLIC)"

public: official build marketlab
	python3 -B scripts/check_market.py --public "$(PUBLIC)" --extended

live-check: official build
	python3 -B scripts/check_market.py --public "$(PUBLIC)" --live --extended

stress: build
	python3 -B scripts/check_engine.py --profile stress

crash: build
	python3 -B scripts/check_crash.py

studies: build
	python3 -B scripts/check_studies.py

universe: build
	python3 -B scripts/check_universe.py $(ARGS)

hot: build
	go run ./cmd/hotbench $(ARGS)

storagebench:
	go -C bench/storage run . $(ARGS)

streambench: build
	go run ./cmd/streambench -profile stress $(ARGS)

soak: build
	go run ./cmd/streambench -profile stress -soak 3m -rate 5000 -burst 50 -readers 4 -writers 2 -eval-rate 20 -sample 15s -tail-burst 15000 -timeout 6m $(ARGS)

bench:
	go test -run='^$$' -bench=. -benchmem ./app/engine ./app/indicator

check:
	go mod verify
	go vet ./...
	go test ./...

race:
	go test -race ./...

lint:
	PATH="$(CURDIR)/bin:$$PATH" golangci-lint run ./...

feed:
	go run ./cmd/replay $(ARGS)

probe:
	go run ./cmd/probe $(ARGS)

smoke: build
	@sh scripts/smoke.sh

linux:
	CGO_ENABLED=0 GOOS=linux GOARCH=$(ARCH) go build -buildvcs=false -trimpath -o bin/server-linux-$(ARCH) ./cmd/server

image:
	docker build -t $(IMAGE) .

container:
	docker run --rm -p 127.0.0.1:$(PORT):8080 -v latch-data:/data -e TWELVE_DATA_API_KEY $(IMAGE)
