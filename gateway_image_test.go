package main

import (
	"os"
	"testing"

	"github.com/codefly-dev/core/resources"
)

func TestParseGatewayImageLock(t *testing.T) {
	image, err := resources.ParseImageLock([]byte(`{
		"name": "ghcr.io/codefly-dev/service-object-storage",
		"digest": "sha256:1205da0743e56b68c12c754438476e8fdd0f05cdb08ce1c9687ddb8d8f0e1669"
	}`), "service-object-storage")
	if err != nil {
		t.Fatalf("resources.ParseImageLock: %v", err)
	}
	const want = "ghcr.io/codefly-dev/service-object-storage@sha256:1205da0743e56b68c12c754438476e8fdd0f05cdb08ce1c9687ddb8d8f0e1669"
	if got := image.FullName(); got != want {
		t.Errorf("FullName() = %q, want %q", got, want)
	}
}

// A lock the agent accepts but that names no immutable image is the failure
// pinning exists to prevent: it produces subjects whose evidence describes
// whatever the registry served, so every malformed shape is refused at load
// rather than carried into a scan.
func TestParseGatewayImageLockRejectsAnythingButASHA256Digest(t *testing.T) {
	for name, lock := range map[string]string{
		"wrong image":      `{"name": "ghcr.io/codefly-dev/another-service", "digest": "sha256:1205da0743e56b68c12c754438476e8fdd0f05cdb08ce1c9687ddb8d8f0e1669"}`,
		"wrong registry":   `{"name": "example.org/service-object-storage", "digest": "sha256:1205da0743e56b68c12c754438476e8fdd0f05cdb08ce1c9687ddb8d8f0e1669"}`,
		"uppercase digest": `{"name": "ghcr.io/codefly-dev/service-object-storage", "digest": "sha256:1205DA0743E56B68C12C754438476E8FDD0F05CDB08CE1C9687DDB8D8F0E1669"}`,
		"extra tag":        `{"name": "ghcr.io/codefly-dev/service-object-storage", "digest": "sha256:1205da0743e56b68c12c754438476e8fdd0f05cdb08ce1c9687ddb8d8f0e1669", "tag": "latest"}`,
		"extra document":   `{"name": "ghcr.io/codefly-dev/service-object-storage", "digest": "sha256:1205da0743e56b68c12c754438476e8fdd0f05cdb08ce1c9687ddb8d8f0e1669"} {}`,
		"no name":          `{"digest": "sha256:1205da0743e56b68c12c754438476e8fdd0f05cdb08ce1c9687ddb8d8f0e1669"}`,
		"no digest":        `{"name": "ghcr.io/codefly-dev/service-object-storage"}`,
		"tag as digest":    `{"name": "ghcr.io/codefly-dev/service-object-storage", "digest": "0.0.3"}`,
		"other algorithm":  `{"name": "ghcr.io/codefly-dev/service-object-storage", "digest": "sha512:1205da07"}`,
		"truncated":        `{"name": "ghcr.io/codefly-dev/service-object-storage", "digest": "sha256:1205da07"}`,
		"not hex":          `{"name": "ghcr.io/codefly-dev/service-object-storage", "digest": "sha256:zzzzda0743e56b68c12c754438476e8fdd0f05cdb08ce1c9687ddb8d8f0e1669"}`,
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := resources.ParseImageLock([]byte(lock), "service-object-storage"); err == nil {
				t.Error("accepted a lock that pins no image")
			}
		})
	}
}

// The embedded copy is what the agent runs; the file on disk is what the
// release reads to tag and to inventory. They are the same bytes, and a test
// reading the file keeps the embed from silently going stale.
func TestGatewayImageMatchesTheLockOnDisk(t *testing.T) {
	lock, err := os.ReadFile("gateway-image.json")
	if err != nil {
		t.Fatalf("read gateway-image.json: %v", err)
	}
	expected, err := resources.ParseImageLock(lock, "service-object-storage")
	if err != nil {
		t.Fatalf("resources.ParseImageLock: %v", err)
	}
	if got, want := gatewayImage.FullName(), expected.FullName(); got != want {
		t.Errorf("gateway image = %q, want the recorded %q", got, want)
	}
}

func TestSourceBranchRequiresLocalGateway(t *testing.T) {
	ctx := t.Context()
	t.Setenv("CODEFLY_BINARY", "")
	t.Setenv("CODEFLY_LOCAL_SOURCE_BRANCH", "feature/revenge")
	t.Setenv(gatewayImageOverrideEnv, "")
	if _, _, err := effectiveGatewayImage(ctx); err == nil {
		t.Fatal("selected branch accepted the published gateway")
	}
	t.Setenv(gatewayImageOverrideEnv, "storage:local")
	image, local, err := effectiveGatewayImage(ctx)
	if err != nil || !local || image.FullName() != "storage:local" {
		t.Fatalf("local gateway = %v, %t, %v", image, local, err)
	}
	t.Setenv("CODEFLY_LOCAL_SOURCE_BRANCH", "")
	t.Setenv(gatewayImageOverrideEnv, "")
	image, local, err = effectiveGatewayImage(ctx)
	if err != nil || local || image != gatewayImage {
		t.Fatalf("default gateway = %v, %t, %v", image, local, err)
	}
}
