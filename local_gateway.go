package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	"github.com/codefly-dev/core/resources"
)

// selectedGatewayImage builds the same gateway used in production with the
// selected local Go module graph. The owner Dockerfile supplies its runtime.
func selectedGatewayImage(ctx context.Context) (*resources.DockerImage, error) {
	codefly := os.Getenv("CODEFLY_BINARY")
	if codefly == "" {
		return nil, fmt.Errorf("local Object Storage image preparation needs the Codefly binary that selected the source branch")
	}
	var selection struct {
		Checkouts []struct {
			Repository, Path, Commit, Branch string
			Dirty                            bool
		}
	}
	inventory, err := gatewayCommand(ctx, nil, codefly, "local-sources", "--json")
	if err != nil {
		return nil, err
	}
	if err := json.Unmarshal([]byte(inventory), &selection); err != nil {
		return nil, fmt.Errorf("decode Codefly local-sources inventory: %w", err)
	}
	for _, checkout := range selection.Checkouts {
		if checkout.Repository != "codefly-dev/service-object-storage" {
			continue
		}
		return buildSelectedGateway(ctx, codefly, checkout.Path, checkout.Branch, checkout.Commit, checkout.Dirty)
	}
	return nil, fmt.Errorf("Codefly source selection is missing codefly-dev/service-object-storage")
}

func buildSelectedGateway(ctx context.Context, codefly, checkout, branch, commit string, dirty bool) (*resources.DockerImage, error) {
	staging, err := os.MkdirTemp("", "codefly-object-storage-image-")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(staging)
	platform, err := gatewayCommand(ctx, nil, "docker", "version", "--format", "{{.Server.Os}}/{{.Server.Arch}}")
	if err != nil {
		return nil, err
	}
	arch, ok := strings.CutPrefix(platform, "linux/")
	if !ok {
		return nil, fmt.Errorf("Object Storage gateway requires a Linux Docker daemon, got %s", platform)
	}
	tree, err := gatewayCommand(ctx, nil, "git", "-C", checkout, "rev-parse", commit+"^{tree}")
	if err != nil {
		return nil, err
	}
	env := []string{"CGO_ENABLED=0", "GOOS=linux", "GOARCH=" + arch}
	_, err = gatewayCommand(ctx, env, codefly, "local-sources", "exec", "--dir", checkout, "--", "go", "build", "-trimpath", "-ldflags=-s -w", "-o", filepath.Join(staging, "service-object-storage"), "./cmd/service-object-storage")
	if err != nil {
		return nil, err
	}
	idfile := filepath.Join(staging, "image.id")
	_, err = gatewayCommand(ctx, nil, "docker", "buildx", "build", "--load", "--platform", platform, "--iidfile", idfile, "--target", "local-runtime",
		"--label", "dev.codefly.source.branch="+branch, "--label", "org.opencontainers.image.revision="+commit, "--label", "dev.codefly.source.tree="+tree,
		"--label", fmt.Sprintf("dev.codefly.source.dirty=%t", dirty), "--file", filepath.Join(checkout, "Dockerfile"), staging)
	if err != nil {
		return nil, err
	}
	data, err := os.ReadFile(idfile)
	if err != nil {
		return nil, err
	}
	image := strings.TrimSpace(string(data))
	fmt.Fprintf(os.Stderr, "Object Storage gateway %s built from %s at %s (tree %s, dirty=%t), image %s\n", branch, checkout, commit, tree, dirty, image)
	return &resources.DockerImage{Name: image}, nil
}

func gatewayCommand(ctx context.Context, env []string, name string, args ...string) (string, error) {
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.Env = append(cmd.Environ(), env...)
	cmd.Stderr = os.Stderr
	out, err := cmd.Output()
	if err != nil {
		return "", fmt.Errorf("local Object Storage gateway: %s %v: %w", name, args, err)
	}
	return strings.TrimSpace(string(out)), nil
}
