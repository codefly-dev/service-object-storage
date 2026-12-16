---
name: local-test-suites
description: Run this repo's integration and end-to-end suites against real MinIO and a real gateway image, and prove they actually executed. Use when a change touches internal/backend, internal/server, the readiness probe, the agent Runtime or Builder, or the image-SBOM path — anywhere `go test ./...` alone does not reach.
---

# Running the real-container suites

`go test ./...` covers the `mem` backend and the gRPC server over it. It never
opens a socket to MinIO, never starts a container, and never inventories an
image. Three
tiers exist, and only the tier you actually ran is evidence:

| Tier | Command shape | What it proves |
|------|---------------|----------------|
| unit | `go test ./...` | logic, `mem` backend, server and Watch behaviour |
| integration | `-tags integration` + live MinIO | the gRPC server against a real S3-compatible store |
| e2e | `-tags e2e` + a built gateway image | the agent Runtime's container lifecycle, GCS key projection, MinIO custody, image SBOM |

## Integration

```bash
docker run -d --name minio -p 127.0.0.1::9000 \
  -e MINIO_ROOT_USER=minioadmin -e MINIO_ROOT_PASSWORD=minioadmin \
  ghcr.io/codefly-dev/minio@sha256:6db9ae5fd307001ad5bb1899a8a4b8f69aebe982f95b7085416953b5f4cc22a5 server /data
docker run -d --name fake-gcs -p 127.0.0.1::4443 \
  fsouza/fake-gcs-server@sha256:d47b4cf8b87006cab8fbbecfa5f06a2a3c5722e464abddc0d107729663d40ec4 \
  -scheme http -public-host localhost
gcs_mapping=$(docker port fake-gcs 4443/tcp)
# Docker picked MinIO's host port; ask it which.
MINIO_ENDPOINT=$(docker port minio 9000/tcp)
for i in $(seq 1 30); do curl -sf "http://$MINIO_ENDPOINT/minio/health/live" && break; sleep 1; done

MINIO_ENDPOINT=$MINIO_ENDPOINT MINIO_ACCESS_KEY=minioadmin \
MINIO_SECRET_KEY=minioadmin MINIO_BUCKET=sos-test \
STORAGE_EMULATOR_HOST="localhost:${gcs_mapping##*:}" GCS_BUCKET=sos-test \
  go test -tags integration -count=1 -v ./internal/integration/...

docker rm -f minio fake-gcs
```

Pull the digest `minio-image.json` records: MinIO built from source by this
repo, because Docker Hub and quay.io no longer serve MinIO anonymously. It is
the image the agent's Runtime pins, so the suite and the Runtime exercise one
MinIO version.

Eight tests run:
- Against MinIO: `TestMinIOFullStack`, `TestMinIOConditionalDelete`,
  `TestMinIOBoundGetMany` (a per-call binding to the same MinIO, admitted as a
  composed endpoint), and `TestProbeAgainstLiveMinIO`. The probe test's
  subtests cover granted access, a missing bucket and refused credentials for
  both probe strategies.
- Against fake-gcs-server: `TestGCSFullStack`, `TestGCSPrefixConfinesKeys`,
  `TestGCSProbe` and `TestGCSBoundAccessToken` (bound List/Stat/Get/GetMany
  with an access-token credential).

`libs/go` has its own MinIO tests behind the same tag and the same
environment, run with `go test -tags integration -count=1 -v ./libs/go/...`:
seven `TestMinIO*` tests (the confinement proof, the defects it must catch,
case, presigned URLs, what is unconfined without the Store, the session policy
against a raw client, and the listing MinIO hides). They skip the same way.

The emulator accepts any caller, so the GCS tests prove the keyless client
path, the prefix and that a bearer-token binding reaches the store. They never
prove Workload Identity, a bucket grant or token validity.

## Proving the run happened

The integration suite **skips silently**. With `MINIO_ENDPOINT` unset every test
calls `t.Skip`, the package prints `ok`, and `go test` exits `0`:

```
$ go test -tags integration ./internal/integration/...
ok  	github.com/codefly-dev/service-object-storage/internal/integration	0.391s   # nothing ran
```

So `ok` is not a result. Count what passed:

```bash
go test -tags integration -count=1 -v ./internal/integration/... 2>&1 | grep -c '^--- PASS'   # expect 8
go test -tags integration -count=1 -v ./internal/integration/... 2>&1 | grep -c '^--- SKIP'   # expect 0
```

`-count=1` matters: a cached pass replays as `ok` too.

Dropping the build tag fails honestly instead — `matched no packages`, exit 1 —
so a missing tag is the error you will notice and a missing endpoint is the one
you will not.

To confirm the suite is really reaching the store rather than passing on
something local, stop the disposable MinIO after recording its assigned port:

```bash
endpoint=$(docker port minio 9000/tcp)
docker stop minio
MINIO_ENDPOINT="$endpoint" MINIO_ACCESS_KEY=minioadmin \
MINIO_SECRET_KEY=minioadmin MINIO_BUCKET=sos-test \
  go test -tags integration -count=1 ./internal/integration/...
# The call to the stopped store fails.
```

## End-to-end

Needs a gateway image built from this tree, and `syft` on PATH for the SBOM
test. The Runtime pulls the MinIO digest itself; pulling it first only moves a
registry failure out of the test:

```bash
docker build -t service-object-storage:e2e .
docker pull ghcr.io/codefly-dev/minio@sha256:6db9ae5fd307001ad5bb1899a8a4b8f69aebe982f95b7085416953b5f4cc22a5

SOS_GATEWAY_IMAGE=service-object-storage:e2e \
  go test -tags e2e -count=1 -timeout 300s .
```

`-timeout 300s` is what CI uses on a dedicated runner; the whole suite completes
in roughly 80s on an idle local daemon. It starts and stops real containers, so
it is not a fast loop — narrow it while iterating: `-run TestImageSBOM` for the
evidence path, `-run TestRuntimeEndToEnd` for the put/get lifecycle,
`-run TestMinIO` for the custody proofs.

The GCS projection test uses a disposable key. Its OAuth token URL points to
container loopback on port zero so the gateway's background readiness probe
cannot exchange a JWT with Google. A refused token exchange is expected here.
This test checks the file mount, permissions and cleanup. It gives no evidence
about access to a live bucket.

**An overloaded Docker daemon fails this suite in a way that reads like a
product bug.** The daemon is shared with every other agent session on the
machine. Under load, the gateway starts and logs `backend access: SERVING`, and
the test still fails with `rpc error: code = DeadlineExceeded`, while teardown
logs `Docker.Stop: cannot stop container … context deadline exceeded` and the
next custody test hangs past the timeout. Nothing in that output points at
Docker. Before believing an e2e failure, count what else is running —
`docker ps -a | wc -l` — and re-run the failing test alone on a quiet daemon.

This tag is **not** uniformly skip-safe. Without `SOS_GATEWAY_IMAGE` the custody
tests fail loudly (`Should NOT be empty`), while `TestRuntimeEndToEndPutGet`,
`TestGCSCredentialProjection`, `TestGatewayStartFailureIsOwnedByRuntime` and
`TestImageSBOMInventoriesTheGatewayImage` skip. A partially-green `e2e` run can
therefore mean the image was never set — check for `SKIP` before reading a pass
as coverage. `TestImageSBOMInventoriesTheGatewayImage` also skips when `syft` is
absent, which is the quiet one: nothing about the failure mentions the image.

## Container hygiene

The Docker daemon is shared with other repos' agent sessions. Interrupted or
failed runs leave containers named `codefly-test-mod-svc-*` behind — a failed
`-tags e2e` run leaves one within seconds. List before you remove, and never
blanket-prune:

```bash
docker ps -a --filter 'name=codefly-test-mod-svc' --format '{{.Names}}\t{{.Status}}'
```

Containers older than your session belong to someone else's run. The custody
tests point `CODEFLY_HOME` at a temp dir, so they select no shared stack and
retain no volume of yours; the containers are the part that outlives them.
