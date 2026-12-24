# Go-SDK für Runnel-Plugins. Ziele: make test | lint | fuzz | bench | api | golden | deps | cover | vulncheck | runnel-test
GOLANGCI_LINT_VERSION := v2.15.0
GOVULNCHECK_VERSION   := v1.9.0
GOVULNCHECK           := bin/tools/$(GOVULNCHECK_VERSION)/govulncheck
# Ohne passendes golangci-lint im PATH: make lint GOLANGCI_LINT=bin/tools/golangci-lint
GOLANGCI_LINT ?= golangci-lint
FUZZTIME      ?= 30s
# Runnel für die Tests gegen den Host, z. B. RUNNEL_BIN=../runnel/bin/runnel
RUNNEL_BIN    ?=

.PHONY: test lint fmt fuzz bench api golden deps cover vulncheck runnel-test

## test: alle Tests mit Race-Detector (Tests gegen Runnel nur mit RUNNEL_BIN)
test:
	RUNNEL_BIN=$(RUNNEL_BIN) go test -race ./...

## lint: golangci-lint für Linux- und Windows-Code
lint:
	$(GOLANGCI_LINT) run ./...
	GOOS=windows $(GOLANGCI_LINT) run ./...

## deps: prüfen, dass das SDK keine Abhängigkeiten hat (nur die Go-Standardbibliothek)
deps:
	scripts/check-no-deps.sh

## fmt: Quelltext formatieren
fmt:
	$(GOLANGCI_LINT) fmt ./...

## fuzz: Protokoll-Schleife, Zeilen der Batches und Konfiguration mit zufälligen Eingaben (je FUZZTIME)
fuzz:
	go test -run '^$$' -fuzz '^FuzzServe$$' -fuzztime $(FUZZTIME) .
	go test -run '^$$' -fuzz '^FuzzDecodeRow$$' -fuzztime $(FUZZTIME) .
	go test -run '^$$' -fuzz '^FuzzDecodeConfig$$' -fuzztime $(FUZZTIME) .

## api: Go-API mit dem letzten Release-Tag vergleichen; Inkompatibles nur mit Eintrag im CHANGELOG
api:
	scripts/apicheck.sh

## golden: Transkripte des Protokolls (testdata/protocol) neu schreiben; danach den Diff prüfen
golden:
	go test -count=1 -run TestGoldenTranscripts -update .

## bench: Durchsatz eines Transforms über das Protokoll (ohne Runnel)
bench:
	go test -run '^$$' -bench . -benchmem .

## cover: Testabdeckung, auch über Paketgrenzen (bin/cover.out, bin/cover.html)
cover:
	mkdir -p bin
	go test -coverpkg=./... -coverprofile=bin/cover.out ./...
	go tool cover -html=bin/cover.out -o bin/cover.html
	go tool cover -func=bin/cover.out | tail -1

## vulncheck: bekannte Schwachstellen in Abhängigkeiten und der Go-Standardbibliothek (wie die CI)
vulncheck: $(GOVULNCHECK)
	$(GOVULNCHECK) ./...

## runnel-test: nur die Tests gegen Runnel (RUNNEL_BIN nötig)
runnel-test:
	@test -n "$(RUNNEL_BIN)" || (echo "set RUNNEL_BIN to the runnel program" && exit 2)
	RUNNEL_BIN=$(abspath $(RUNNEL_BIN)) go test -count=1 -run WithRunnel ./...

bin/tools/golangci-lint:
	GOBIN=$(CURDIR)/bin/tools go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(GOLANGCI_LINT_VERSION)

$(GOVULNCHECK):
	GOBIN=$(CURDIR)/$(dir $@) go install golang.org/x/vuln/cmd/govulncheck@$(GOVULNCHECK_VERSION)
