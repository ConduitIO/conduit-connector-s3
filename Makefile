VERSION=$(shell git describe --tags --dirty --always)

.PHONY: build
build:
	go build -ldflags "-X 'github.com/conduitio/conduit-connector-s3.version=${VERSION}'" -o conduit-connector-s3 cmd/connector/main.go

.PHONY: test
test:
	go test $(GOTEST_FLAGS) -race ./...

# test-integration-s3 starts the MinIO container (test/docker-compose.yml),
# runs the S3-compatible-store integration tests (TestS3MinIO* in destination,
# TestSource_MinIO and every TestMinIO_* regression test in source) against it
# and stops the container again. Name a new test that needs MinIO TestMinIO_<Name>.
#
# Both packages are tested by a single `go test` invocation on purpose: an
# environment-variable prefix applies only to the command it precedes, so a
# `go test ./destination && go test ./source` shape would run the source tests
# with none of these variables set, they would skip, and the target would still
# exit 0. -p 1 keeps the two packages from running against MinIO concurrently.
#
# MINIO_ENDPOINT, not AWS_ENDPOINT_URL: the AWS SDK reads AWS_ENDPOINT_URL
# itself, so setting it would point the client at MinIO whether or not the
# connector's own aws.endpoint configuration works, and the tests would pass
# even with that plumbing removed. `env -u` additionally clears it out of the
# caller's environment; the tests fail loudly if it is set anyway.
.PHONY: test-integration-s3
test-integration-s3:
	docker compose -f test/docker-compose.yml up -d --wait
	@trap 'docker compose -f test/docker-compose.yml down' EXIT; \
		env -u AWS_ENDPOINT_URL \
		AWS_ACCESS_KEY_ID=conduitminio \
		AWS_SECRET_ACCESS_KEY=conduitminiosecret \
		AWS_S3_BUCKET=conduit-s3-minio-test \
		AWS_REGION=us-east-1 \
		MINIO_ENDPOINT=http://localhost:9000 \
		go test -race -count=1 -p 1 -run '^(TestS3MinIO.*|TestS3Parquet|TestSource_.*|TestMinIO_.*)$$' ./destination ./source

# test-integration-ambient runs the ambient-credentials tests (AWS default
# credential chain under the Conduit operator policy) against a TLS MinIO on an
# ephemeral port, with a mocked IMDS and a mocked STS web-identity endpoint.
# No AWS account is needed. See scripts/test-integration-ambient.sh.
.PHONY: test-integration-ambient
test-integration-ambient:
	scripts/test-integration-ambient.sh

# test-acceptance runs SDK acceptance suite v2 against MinIO and writes the
# report to acceptance-report.json (see docs in the SDK,
# docs/acceptance-tests-v2.md). The report counts only if scripts/check-acceptance-report.sh
# accepts it: finished, complete, passed, no unexplained skips.
.PHONY: test-acceptance
test-acceptance:
	docker compose -f test/docker-compose.yml up -d --wait
	@rm -f acceptance-report.json
	@trap 'docker compose -f test/docker-compose.yml down -v' EXIT; \
		env -u AWS_ENDPOINT_URL \
		AWS_ACCESS_KEY_ID=conduitminio \
		AWS_SECRET_ACCESS_KEY=conduitminiosecret \
		AWS_REGION=us-east-1 \
		MINIO_ENDPOINT=http://localhost:9000 \
		CONDUIT_ACCEPTANCE_REPORT=$(CURDIR)/acceptance-report.json \
		go test -race -count=1 -timeout 40m -run '^TestAcceptanceV2$$' .
	@scripts/check-acceptance-report.sh acceptance-report.json

# Guard mutation gate (tools/guardmut): removes each `// guard:` marker in
# source, destination and config and requires the named tests to fail. No Docker:
# every guard names unit tests.
.PHONY: guardmut
guardmut:
	cd tools && go run ./guardmut -root .. -dirs source,destination,config \
		-baseline ../.github/guardmut-baseline.txt -guards ../.github/guardmut-guards.txt -timeout 10m $(GUARDMUT_FLAGS)

.PHONY: lint
lint:
	golangci-lint run

.PHONY: fmt
fmt:
	gofumpt -l -w .

.PHONY: generate
generate:
	go generate ./...
	conn-sdk-cli readmegen -w

.PHONY: install-tools
install-tools:
	@echo Installing tools from tools/go.mod
	@go list -modfile=tools/go.mod tool | xargs -I % go list -modfile=tools/go.mod -f "%@{{.Module.Version}}" % | xargs -tI % go install %
	@go mod tidy

# test-chaos runs the SIGKILL chaos tests (test/chaos) against MinIO and
# ElasticMQ (an SQS-compatible queue, for notification mode) with a
# pinned Conduit release binary. Set CONDUIT_BIN to it, and
# CONDUIT_BIN_ARCHV2 to a release with --preview.pipeline-arch-v2 (v0.22.3)
# for the notification test's arch-v2 run; the CI workflow chaos.yml
# downloads and verifies both releases.
.PHONY: test-chaos
test-chaos:
	docker compose -f test/docker-compose.yml up -d --wait
	@trap 'docker compose -f test/docker-compose.yml down -v' EXIT; \
		env -u AWS_ENDPOINT_URL MINIO_ENDPOINT=http://localhost:9000 SQS_ENDPOINT=http://localhost:9324 \
		go test -tags chaos -count=1 -timeout 15m -v ./test/chaos
