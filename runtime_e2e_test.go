//go:build e2e

// This file drives the agent Runtime through its real lifecycle — Load → Init
// → Start — standing up the gateway and a local MinIO container exactly as
// `codefly run` does, then performs a real Put/Get over the advertised gRPC
// endpoint. It replaces the manual grpcurl check the runtime path was validated
// with. Run with:
//
//	SOS_GATEWAY_IMAGE=<locally-built gateway image> go test -tags e2e .
//
// Without an override, a selected branch builds the gateway; ordinary runs use the lock.
package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"net"
	"net/url"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	basev1 "github.com/codefly-dev/core/generated/go/codefly/base/v1"
	builderv1 "github.com/codefly-dev/core/generated/go/codefly/services/builder/v1"
	runtimev1 "github.com/codefly-dev/core/generated/go/codefly/services/runtime/v1"
	"github.com/codefly-dev/core/network"
	"github.com/codefly-dev/core/resources"
	dockerrun "github.com/codefly-dev/core/runners/dockerrun"
	"github.com/codefly-dev/core/shared"
	"github.com/stretchr/testify/require"
	"golang.org/x/oauth2/google"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	storagev1 "github.com/codefly-dev/service-object-storage/gen/codefly/storage/v1"
	objectstorage "github.com/codefly-dev/service-object-storage/libs/go"
)

// TestRuntimeEndToEndPutGet scaffolds a service through the Builder, drives the
// Runtime lifecycle against the real containers, and round-trips bytes through
// the started gateway — the honest end-to-end path a consumer takes.
func TestRuntimeEndToEndPutGet(t *testing.T) {
	t.Setenv(resources.EnvironmentPrefix, resources.LocalEnvironment().Name)
	ctx := context.Background()

	rt, networkMappings, runtimeContext := loadedRuntime(t, ctx)

	// Register teardown before Init: Init starts the MinIO and gateway containers
	// one after the other, so a failure between them (MinIO up, gateway not) must
	// still clean up what did start. Destroy nil-checks each environment, so it is
	// safe even if Init failed before starting anything. The flag keeps this
	// safety net from running a second Shutdown after the explicit teardown the
	// test asserts on below.
	destroyed := false
	defer func() {
		if !destroyed {
			_, _ = rt.Destroy(context.Background(), &runtimev1.DestroyRequest{})
		}
	}()

	init, err := rt.Init(ctx, &runtimev1.InitRequest{
		RuntimeContext:          runtimeContext,
		ProposedNetworkMappings: networkMappings,
	})
	require.NoError(t, err)
	require.NotNil(t, init)
	// Init reports a lifecycle failure in its status, not as a returned error —
	// the agent contract hands the CLI a diagnostic rather than a transport
	// fault. Asserting only NoError walks on with a nil gatewayEnv and dies in a
	// nil dereference below that says nothing about the actual cause (an image
	// that cannot be pulled, say); this surfaces the message instead.
	require.Equal(t, runtimev1.InitStatus_READY, init.GetStatus().GetState(), init.GetStatus().GetMessage())

	start, err := rt.Start(ctx, &runtimev1.StartRequest{})
	require.NoError(t, err)
	require.Equal(t, runtimev1.StartStatus_STARTED, start.GetStatus().GetState(), start.GetStatus().GetMessage())

	// The gateway serves local clients and container peers. Internal MinIO
	// only needs the host for bootstrap and recovery.
	gatewayID, err := rt.gatewayEnv.ContainerID()
	require.NoError(t, err)
	if branch := os.Getenv("CODEFLY_LOCAL_SOURCE_BRANCH"); branch != "" && os.Getenv(gatewayImageOverrideEnv) == "" {
		labels, err := exec.Command("docker", "inspect", "--format", "{{json .Config.Labels}}", gatewayID).Output()
		require.NoError(t, err)
		var receipt map[string]string
		require.NoError(t, json.Unmarshal(labels, &receipt))
		require.Equal(t, branch, receipt["dev.codefly.source.branch"])
		require.Regexp(t, "^[0-9a-f]{40}$", receipt["org.opencontainers.image.revision"])
		require.Regexp(t, "^[0-9a-f]{40}$", receipt["dev.codefly.source.tree"])
	}
	requirePrivatePeerPort(t, gatewayID, gatewayContainerPort)
	minioID, err := rt.minioEnv.ContainerID()
	require.NoError(t, err)
	requireMinIOFilesystemOwner(t, rt, minioID)
	requirePublishedOnLoopbackOnly(t, minioID, minioContainerPort)
	requireContainerParentService(t, rt, minioID)
	requireContainerParentService(t, rt, gatewayID)

	conf, err := resources.ExtractConfiguration(init.RuntimeConfigurations, resources.NewRuntimeContextNative())
	require.NoError(t, err)
	endpoint, err := resources.GetConfigurationValue(ctx, conf, "object-storage", "endpoint")
	require.NoError(t, err)
	require.NotEmpty(t, endpoint)
	connection, err := resources.GetConfigurationValue(ctx, conf, "object-storage", "connection")
	require.NoError(t, err)

	token, err := resources.GetConfigurationValue(ctx, conf, "object-storage", "token")
	require.NoError(t, err)
	require.NotEmpty(t, token, "the runtime must hand consumers a gateway credential")
	require.NotContains(t, endpoint, token, "endpoint must not carry the credential")
	require.NotContains(t, connection, token, "connection string must not carry the credential")
	requireTokenIsSecret(t, conf, token)

	// Every RPC an unauthenticated peer on the published port could try — unary,
	// client-streaming and server-streaming — must be refused before it reaches
	// the backend.
	requireUnauthenticatedPeerIsRefused(t, endpoint)

	client, conn, err := objectstorage.OpenGateway(ctx, endpoint, token)
	require.NoError(t, err)
	defer conn.Close()

	key := "e2e/hello.txt"
	payload := []byte("real bytes through the agent runtime")

	st, err := client.Put(ctx)
	require.NoError(t, err)
	require.NoError(t, st.Send(&storagev1.PutRequest{Kind: &storagev1.PutRequest_Header{Header: &storagev1.PutHeader{
		Key:         key,
		TotalSize:   int64(len(payload)),
		ContentType: "text/plain",
	}}}))
	require.NoError(t, st.Send(&storagev1.PutRequest{Kind: &storagev1.PutRequest_Data{Data: payload}}))
	pr, err := st.CloseAndRecv()
	require.NoError(t, err)
	require.NotEmpty(t, pr.GetEtag())

	gs, err := client.Get(ctx, &storagev1.GetRequest{Key: key})
	require.NoError(t, err)
	var body []byte
	var hdr *storagev1.GetHeader
	for {
		msg, rerr := gs.Recv()
		if rerr == io.EOF {
			break
		}
		require.NoError(t, rerr)
		if h := msg.GetHeader(); h != nil {
			hdr = h
		}
		body = append(body, msg.GetData()...)
	}
	require.Equal(t, payload, body)
	require.Equal(t, "text/plain", hdr.GetInfo().GetContentType())
	require.Equal(t, int64(len(payload)), hdr.GetInfo().GetSize())

	peer, err := resources.ExtractConfiguration(init.RuntimeConfigurations, resources.NewRuntimeContextContainer())
	require.NoError(t, err)
	requirePeerHealth(t, gatewayID, peer)

	// The gateway dialed MinIO by alias on the service network, never through a
	// published host port.
	network := rt.minioNetworkName()
	require.Equal(t, network, rt.minioNetwork)
	gatewayEnv, err := exec.Command("docker", "inspect", "-f", `{{join .Config.Env "\n"}}`, gatewayID).Output()
	require.NoError(t, err)
	require.Contains(t, strings.Split(string(gatewayEnv), "\n"), fmt.Sprintf("SOS_ENDPOINT=http://%s:%d", minioNetworkAlias, minioContainerPort))

	// Teardown owns exactly what it started: both containers — including the
	// only place the session token lives — and the network they shared.
	_, err = rt.Destroy(context.Background(), &runtimev1.DestroyRequest{})
	require.NoError(t, err)
	destroyed = true
	requireContainerRemoved(t, gatewayID)
	requireContainerRemoved(t, minioID)
	require.Error(t, exec.Command("docker", "network", "inspect", network).Run(), "network %s survived teardown", network)
}

// requireContainerParentService checks the same Docker metadata the CLI reads,
// through Core's public parser; suffixes are never used as ownership evidence.
func requireContainerParentService(t *testing.T, rt *Runtime, containerID string) {
	t.Helper()
	out, err := exec.Command("docker", "inspect", "-f", `{{json .Config.Labels}}`, containerID).Output()
	require.NoError(t, err)
	var labels map[string]string
	require.NoError(t, json.Unmarshal(out, &labels))
	parent, err := dockerrun.ContainerServiceIdentity(labels)
	require.NoError(t, err)
	require.NotNil(t, parent)
	require.Equal(t, rt.Identity.Module, parent.Module)
	require.Equal(t, rt.Identity.Name, parent.Name)
}

// requireContainerRemoved asserts the container no longer exists on the daemon.
func requireContainerRemoved(t *testing.T, containerID string) {
	t.Helper()
	err := exec.Command("docker", "inspect", containerID).Run()
	require.Error(t, err, "container %s survived teardown", containerID)
}

// requireTokenIsSecret asserts the gateway credential is carried as a
// secret-marked configuration value, so nothing downstream logs or renders it.
func requireTokenIsSecret(t *testing.T, conf *basev1.Configuration, token string) {
	t.Helper()
	for _, info := range conf.GetInfos() {
		for _, value := range info.GetConfigurationValues() {
			if value.GetKey() == "token" {
				require.Equal(t, token, value.GetValue())
				require.True(t, value.GetSecret(), "gateway token must be marked secret")
				return
			}
		}
	}
	t.Fatal("no token value in the runtime configuration")
}

// requireUnauthenticatedPeerIsRefused dials the published gateway port the way
// any other host on the network could — no credential at all, then a plausible
// wrong one — and asserts every read, write, delete, presign and subscribe is
// rejected. This is the acceptance case for the all-interface binding asserted
// above: reachable, but useless without the session token.
func requireUnauthenticatedPeerIsRefused(t *testing.T, endpoint string) {
	t.Helper()
	peers := map[string]string{
		"no credentials": "",
		"wrong token":    strings.Repeat("0", 64),
	}
	for peerName, token := range peers {
		client, conn, err := objectstorage.OpenGateway(t.Context(), endpoint, token)
		require.NoError(t, err)

		for rpcName, call := range map[string]func(context.Context, storagev1.ObjectStorageClient) error{
			"Capabilities": func(ctx context.Context, c storagev1.ObjectStorageClient) error {
				_, err := c.Capabilities(ctx, &storagev1.CapabilitiesRequest{})
				return err
			},
			"Stat": func(ctx context.Context, c storagev1.ObjectStorageClient) error {
				_, err := c.Stat(ctx, &storagev1.StatRequest{Key: "e2e/hello.txt"})
				return err
			},
			"Delete": func(ctx context.Context, c storagev1.ObjectStorageClient) error {
				_, err := c.Delete(ctx, &storagev1.DeleteRequest{Key: "e2e/hello.txt"})
				return err
			},
			"Presign": func(ctx context.Context, c storagev1.ObjectStorageClient) error {
				_, err := c.Presign(ctx, &storagev1.PresignRequest{Key: "e2e/hello.txt", ExpirySeconds: 60})
				return err
			},
			"Put": func(ctx context.Context, c storagev1.ObjectStorageClient) error {
				st, sErr := c.Put(ctx)
				if sErr != nil {
					return sErr
				}
				if sErr = st.Send(&storagev1.PutRequest{Kind: &storagev1.PutRequest_Header{
					Header: &storagev1.PutHeader{Key: "e2e/intruder.txt", TotalSize: 4},
				}}); sErr != nil && sErr != io.EOF {
					return sErr
				}
				_, sErr = st.CloseAndRecv()
				return sErr
			},
			"Get": func(ctx context.Context, c storagev1.ObjectStorageClient) error {
				st, sErr := c.Get(ctx, &storagev1.GetRequest{Key: "e2e/hello.txt"})
				if sErr != nil {
					return sErr
				}
				_, sErr = st.Recv()
				return sErr
			},
			"Watch": func(ctx context.Context, c storagev1.ObjectStorageClient) error {
				st, sErr := c.Watch(ctx, &storagev1.WatchRequest{})
				if sErr != nil {
					return sErr
				}
				_, sErr = st.Recv()
				return sErr
			},
		} {
			t.Run(peerName+"/"+rpcName, func(t *testing.T) {
				cctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				err := call(cctx, client)
				require.Error(t, err)
				require.Equal(t, codes.Unauthenticated, status.Code(err), "got %v", err)
			})
		}
		_ = conn.Close()
	}
}

// loadedRuntime scaffolds a service through the Builder and returns a Runtime
// loaded against it, with the network mappings and runtime context Init needs.
//
// The native runtime context puts the test process on the host, so both the
// Runtime's readiness probe and the test reach the gateway at localhost:<hostPort>;
// the gateway reaches MinIO through its private service network.
func loadedRuntime(t *testing.T, ctx context.Context) (*Runtime, []*basev1.NetworkMapping, *basev1.RuntimeContext) {
	t.Helper()

	// Keep all persistent test data outside the developer's real Codefly home.
	codeflyHome, err := filepath.EvalSymlinks(t.TempDir())
	require.NoError(t, err)
	t.Setenv(resources.CodeflyHomeEnv, codeflyHome)
	workspace := &resources.Workspace{Name: "test"}
	tmpDir := t.TempDir()
	serviceName := fmt.Sprintf("svc-%v", time.Now().UnixMilli())
	service := resources.Service{Name: serviceName, Version: "test-me"}
	require.NoError(t, service.SaveAtDir(ctx, path.Join(tmpDir, "mod", service.Name)))

	identity := &basev1.ServiceIdentity{
		Name:                service.Name,
		Version:             service.Version,
		Module:              "mod",
		Workspace:           workspace.Name,
		WorkspacePath:       tmpDir,
		RelativeToWorkspace: fmt.Sprintf("mod/%s", service.Name),
	}

	builder := NewBuilder()
	_, err = builder.Load(ctx, &builderv1.LoadRequest{
		DisableCatch: true,
		Identity:     identity,
		CreationMode: &builderv1.CreationMode{Communicate: false},
	})
	require.NoError(t, err)
	_, err = builder.Create(ctx, &builderv1.CreateRequest{})
	require.NoError(t, err)

	rt := NewRuntime()

	networkManager, err := network.NewRuntimeManager(ctx, nil)
	require.NoError(t, err)
	networkManager.WithTemporaryPorts()

	env := resources.LocalEnvironment()

	_, err = rt.Load(ctx, &runtimev1.LoadRequest{
		Identity:     identity,
		Environment:  shared.Must(env.Proto()),
		DisableCatch: true,
	})
	require.NoError(t, err)
	require.Equal(t, 1, len(rt.Endpoints))

	runtimeContext := resources.NewRuntimeContextNative()
	networkMappings, err := networkManager.GenerateNetworkMappings(ctx, env, workspace, rt.Identity, rt.Endpoints, runtimeContext)
	require.NoError(t, err)

	return rt, networkMappings, runtimeContext
}

// requirePrivatePeerPort rejects every unexpected host binding, including a
// wildcard beside the expected loopback binding. Linux needs its bridge too.
func requirePrivatePeerPort(t *testing.T, containerID string, containerPort int) {
	t.Helper()
	out, err := exec.Command("docker", "inspect", "-f",
		fmt.Sprintf(`{{range (index .NetworkSettings.Ports "%d/tcp")}}{{.HostIp}} {{end}}`, containerPort),
		containerID).Output()
	require.NoError(t, err)
	want := []string{net.IPv4(127, 0, 0, 1).String()}
	if runtime.GOOS == "linux" {
		gateways, err := exec.Command("docker", "network", "inspect", "bridge", "-f", `{{range .IPAM.Config}}{{.Gateway}} {{end}}`).Output()
		require.NoError(t, err)
		for _, gateway := range strings.Fields(string(gateways)) {
			if ip := net.ParseIP(gateway); ip.To4() != nil && ip.IsPrivate() {
				want = append(want, gateway)
				break
			}
		}
		require.Len(t, want, 2, "Linux needs a private IPv4 bridge gateway")
	}
	require.ElementsMatch(t, want, strings.Fields(string(out)))
}

// requirePeerHealth checks the named gateway service from a peer on Docker's
// default network. The peer never receives the bucket credential.
func requirePeerHealth(t *testing.T, gatewayID string, conf *basev1.Configuration) {
	t.Helper()
	ctx := t.Context()
	endpoint, err := resources.GetConfigurationValue(ctx, conf, "object-storage", "endpoint")
	require.NoError(t, err)
	image, err := exec.CommandContext(ctx, "docker", "inspect", "-f", "{{.Image}}", gatewayID).Output()
	require.NoError(t, err)
	probe := filepath.Join(t.TempDir(), "probe")
	build := exec.CommandContext(ctx, "go", "build", "-o", probe, "./testdata/peer-health")
	build.Env = append(os.Environ(), "GOOS=linux", "CGO_ENABLED=0")
	out, err := build.CombinedOutput()
	require.NoError(t, err, string(out))
	args := []string{"run", "--rm", "--mount", "type=bind,source=" + probe + ",target=/probe,readonly", "--entrypoint", "/probe"}
	if runtime.GOOS == "linux" {
		host, _, err := net.SplitHostPort(endpoint)
		require.NoError(t, err)
		args = append(args, "--add-host", host+":host-gateway")
	}
	cmd := exec.CommandContext(ctx, "docker", append(args, strings.TrimSpace(string(image)), endpoint)...)
	out, err = cmd.CombinedOutput()
	require.NoError(t, err, string(out))
}

// requirePublishedOnLoopbackOnly asserts the container port is published, and
// only on 127.0.0.1.
func requirePublishedOnLoopbackOnly(t *testing.T, containerID string, containerPort int) {
	t.Helper()
	out, err := exec.Command("docker", "inspect", "-f",
		fmt.Sprintf(`{{range (index .NetworkSettings.Ports "%d/tcp")}}{{.HostIp}} {{end}}`, containerPort),
		containerID).Output()
	require.NoError(t, err)
	hostIPs := strings.Fields(string(out))
	require.NotEmpty(t, hostIPs, "container port %d has no published host binding", containerPort)
	for _, ip := range hostIPs {
		require.Equal(t, "127.0.0.1", ip, "container port %d must be published loopback-only", containerPort)
	}
}

// probeImage is a shell-carrying image used to read what the gateway container
// sees; the gateway image itself is distroless and has no shell.
const probeImage = "busybox:1.36"

// TestGCSCredentialProjection drives Init against the gcs backend with a
// disposable service-account key on the host and proves the gateway reads that
// key from the declared container path, read-only, while the host path never
// reaches the container.
func TestGCSCredentialProjection(t *testing.T) {
	if os.Getenv("SOS_GATEWAY_IMAGE") == "" {
		t.Skip("SOS_GATEWAY_IMAGE not set; skipping gcs credential projection test")
	}
	ctx := context.Background()

	hostDir := t.TempDir()
	keyFile := path.Join(hostDir, "gcs-key.json")
	key := disposableServiceAccountKey(t)
	// Reject a cloud token endpoint before the gateway starts its background probe.
	jwt, err := google.JWTConfigFromJSON(key)
	require.NoError(t, err)
	tokenURL, err := url.Parse(jwt.TokenURL)
	require.NoError(t, err)
	require.True(t, net.ParseIP(tokenURL.Hostname()).IsLoopback(), "credential projection must stay on container loopback")
	require.Equal(t, "0", tokenURL.Port(), "the fixture must never reach a token service")
	require.NoError(t, os.WriteFile(keyFile, key, 0o600))
	digest := fmt.Sprintf("%x", sha256.Sum256(key))

	rt, networkMappings, runtimeContext := loadedRuntime(t, ctx)
	defer func() { _, _ = rt.Destroy(context.Background(), &runtimev1.DestroyRequest{}) }()

	init, err := rt.Init(ctx, &runtimev1.InitRequest{
		RuntimeContext:          runtimeContext,
		ProposedNetworkMappings: networkMappings,
		Configuration: &basev1.Configuration{Infos: []*basev1.ConfigurationInformation{{
			Name: "object-storage",
			ConfigurationValues: []*basev1.ConfigurationValue{
				{Key: "SOS_BACKEND", Value: "gcs"},
				{Key: "SOS_GCS_CREDENTIALS_FILE", Value: keyFile},
			},
		}}},
	})
	require.NoError(t, err)
	require.Equal(t, runtimev1.InitStatus_READY, init.GetStatus().GetState(), init.GetStatus().GetMessage())
	require.Nil(t, rt.minioEnv, "a gcs run must not stand up the local MinIO fixture")

	projected := rt.gcsCredentialsHostFile
	require.NotEmpty(t, projected)

	gatewayID, err := rt.gatewayEnv.ContainerID()
	require.NoError(t, err)

	mounts := dockerInspect(t, gatewayID, `{{range .Mounts}}{{.Source}}:{{.Destination}} {{end}}`)
	require.Equal(t, []string{projected + ":" + gcsCredentialsContainerPath}, strings.Fields(mounts),
		"the gateway must mount the projected key and nothing else")
	require.NotContains(t, mounts, hostDir, "the operator's key directory must not be mounted")

	env := dockerInspect(t, gatewayID, `{{range .Config.Env}}{{.}}{{"\n"}}{{end}}`)
	require.Contains(t, strings.Fields(env), "SOS_GCS_CREDENTIALS_FILE="+gcsCredentialsContainerPath)
	require.NotContains(t, env, keyFile, "the gateway must never be handed the host path")

	// The read-only guarantee rests on the gateway not owning the file and not
	// being root, so the container must actually run as the declared user
	// whatever image SOS_GATEWAY_IMAGE names.
	require.Equal(t, gatewayContainerUser, strings.TrimSpace(dockerInspect(t, gatewayID, `{{.Config.User}}`)))

	// The probe runs as that same user, so what it can read and write is what the
	// gateway can. It reports a digest rather than the key, so no credential bytes
	// reach the test log. Only stdout is read: docker writes image-pull progress
	// to stderr, and a daemon without the probe image cached would otherwise mix
	// that chatter into the probe's answer.
	probe := exec.Command("docker", "run", "--rm", "--user", gatewayContainerUser,
		"--mount", fmt.Sprintf("type=bind,source=%s,target=%s", projected, gcsCredentialsContainerPath),
		probeImage, "sh", "-c", fmt.Sprintf(
			`sha256sum %[1]s | cut -d' ' -f1; if (echo tampered >> %[1]s) 2>/dev/null; then echo WRITABLE; else echo READONLY; fi`,
			gcsCredentialsContainerPath))
	var probeErr bytes.Buffer
	probe.Stderr = &probeErr
	out, err := probe.Output()
	require.NoError(t, err, probeErr.String())
	require.Equal(t, []string{digest, "READONLY"}, strings.Fields(string(out)))

	onHost, err := os.ReadFile(keyFile)
	require.NoError(t, err)
	require.Equal(t, key, onHost, "the operator's key must be untouched")

	_, err = rt.Destroy(ctx, &runtimev1.DestroyRequest{})
	require.NoError(t, err)
	_, err = os.Stat(projected)
	require.True(t, os.IsNotExist(err), "Destroy must remove the projected key from the host")
}

func dockerInspect(t *testing.T, containerID, format string) string {
	t.Helper()
	out, err := exec.Command("docker", "inspect", "-f", format, containerID).Output()
	require.NoError(t, err)
	return string(out)
}

// disposableServiceAccountKey builds a structurally valid GCS service-account
// key around a freshly generated private key. It authenticates against nothing —
// it exists so the gateway's GCS client opens and the projection can be observed
// end to end without a real cloud credential.
func disposableServiceAccountKey(t *testing.T) []byte {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	der, err := x509.MarshalPKCS8PrivateKey(key)
	require.NoError(t, err)
	blob, err := json.Marshal(map[string]string{
		"type":         "service_account",
		"project_id":   "codefly-projection-test",
		"private_key":  string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der})),
		"client_email": "projection-test@codefly-projection-test.iam.gserviceaccount.com",
		// The readiness probe tries to exchange a JWT even for a fabricated
		// key. Loopback port zero has no token service inside the container.
		"token_uri": "https://" + net.JoinHostPort(loopbackHosts[0], "0") + "/token",
	})
	require.NoError(t, err)
	return blob
}

// TestGatewayStartFailureIsOwnedByRuntime covers the ownership rule with a real
// failed start: Docker refuses a container whose published port another
// container already holds. dockerrun removes the container it could not start,
// but the environment around it still holds an open Docker client, and a
// container that was already present and merely failed to restart is not
// removed at all. Both are released only by Shutdown, so the Runtime has to own
// the environment before it is started rather than after.
func TestGatewayStartFailureIsOwnedByRuntime(t *testing.T) {
	if os.Getenv("SOS_GATEWAY_IMAGE") == "" {
		t.Skip("SOS_GATEWAY_IMAGE not set; skipping gateway rollback test")
	}
	ctx := context.Background()

	port := holdPortInDocker(t)

	rt, _, _ := loadedRuntime(t, ctx)
	require.NoError(t, rt.LoadConfiguration(ctx, nil))
	// startGateway publishes the resolved bearer, so the container under test is
	// the one Init would have built: the held port is the only reason it fails.
	token, err := rt.resolveGatewayToken()
	require.NoError(t, err)
	rt.gatewayToken = token

	containerName := dockerrun.ContainerName(rt.UniqueWithWorkspace() + "-gateway")

	image, _, err := effectiveGatewayImage(ctx)
	require.NoError(t, err)
	require.Error(t, rt.startGateway(ctx, port, image))
	require.NotNil(t, rt.gatewayEnv,
		"the Runtime must own the environment it created, or nothing can release it")

	require.NoError(t, rt.teardown(ctx))
	require.Nil(t, rt.gatewayEnv)
	require.Empty(t, containersNamed(t, containerName))
	require.NoDirExists(t, path.Join(resources.CodeflyHomeDir(), "runtime-credentials"))
}

// holdPortInDocker publishes a free host port from a throwaway container and
// returns it, so the next container asking for it is refused by the daemon.
func holdPortInDocker(t *testing.T) uint16 {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	port := uint16(listener.Addr().(*net.TCPAddr).Port)
	require.NoError(t, listener.Close())

	name := fmt.Sprintf("sos-port-holder-%d", port)
	out, err := exec.Command("docker", "run", "-d", "--name", name,
		"-p", fmt.Sprintf("%s:%d", listener.Addr(), gatewayContainerPort), probeImage, "sleep", "300").CombinedOutput()
	require.NoError(t, err, string(out))
	t.Cleanup(func() { _ = exec.Command("docker", "rm", "-f", name).Run() })
	return port
}

func containersNamed(t *testing.T, name string) string {
	t.Helper()
	out, err := exec.Command("docker", "ps", "-a", "--filter", "name=^/"+name+"$", "--format", "{{.Names}}").Output()
	require.NoError(t, err)
	return strings.TrimSpace(string(out))
}
