package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	miniogo "github.com/minio/minio-go/v7"
	miniocreds "github.com/minio/minio-go/v7/pkg/credentials"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/codefly-dev/core/callertoken"
	basev1 "github.com/codefly-dev/core/generated/go/codefly/base/v1"
	runtimev1 "github.com/codefly-dev/core/generated/go/codefly/services/runtime/v1"

	"github.com/codefly-dev/core/agents/services"
	"github.com/codefly-dev/core/agents/services/sbom"
	"github.com/codefly-dev/core/resources"
	dockerrun "github.com/codefly-dev/core/runners/dockerrun"
	"github.com/codefly-dev/core/wool"

	storagev1 "github.com/codefly-dev/service-object-storage/gen/codefly/storage/v1"
)

// gatewayContainerPort is the port the gateway listens on inside its container
// (SOS_LISTEN default). The agent maps the assigned host port onto it.
const gatewayContainerPort = 9464

// minioContainerPort is MinIO's S3 API port inside its container.
const minioContainerPort = 9000

// gcsCredentialsContainerPath is where the gateway container reads its GCS
// service-account key. The agent projects the operator's host file there and
// points SOS_GCS_CREDENTIALS_FILE at this path, so the value the gateway sees
// is always a container path.
const gcsCredentialsContainerPath = "/codefly/credentials/gcs-service-account.json"

// gatewayContainerUser is the unprivileged uid:gid the gateway runs as. The
// published image already declares it, but SOS_GATEWAY_IMAGE can name another
// one, and the projected credential is kept unwritable by file mode alone — a
// container running as root would ignore that. Setting the user explicitly makes
// the guarantee hold for whichever image is run.
const gatewayContainerUser = "65532:65532"

// readinessBudget bounds the whole wait for the gateway in Start: one overall
// deadline, so a slow attempt spends the budget instead of extending it.
const readinessBudget = 60 * time.Second

// readinessProbeTimeout bounds a single Ready call, and readinessPollInterval
// paces the retries between them. Ready answers from the gateway's last
// background probe rather than probing inline, so this bounds the RPC itself,
// not a backend round trip.
const (
	readinessProbeTimeout = 5 * time.Second
	readinessPollInterval = time.Second
)

// localMinioUser is the root user for the agent-managed local MinIO. The
// password is generated per run (see startLocalMinIO), so no container on the
// service network and no process on this host holds a well-known credential.
const localMinioUser = "minioadmin"

// containerEnvironment is the part of dockerrun.DockerEnvironment the Runtime
// owns: something it can identify, stop, start again and tear down. Stopping
// and teardown are the paths that have to keep working when Docker does not,
// so they are reachable through this seam.
type containerEnvironment interface {
	ContainerID() (string, error)
	// Init starts the environment's container, or starts it again when it
	// exists and is stopped.
	Init(context.Context) error
	// Stop stops the container and keeps it.
	Stop(context.Context) error
	// Shutdown stops and removes it.
	Shutdown(context.Context) error
}

type Runtime struct {
	*services.DefaultRuntime
	*Service

	minioEnv   containerEnvironment
	gatewayEnv containerEnvironment
	// stopped records that Stop stopped the containers Init started, so a
	// Start that follows it starts them again (resume).
	stopped bool

	// minioHostPort is the loopback host port MinIO is mapped to. Only the agent
	// (a host process) uses it; the gateway container reaches MinIO on
	// minioNetwork instead.
	minioHostPort uint16
	// minioNetwork is the Docker network the gateway and MinIO share, once the
	// agent has attached a container to it.
	minioNetwork string
	// networkClient opens the Docker API for the network steps; nil uses core's
	// client. Tests substitute a fake.
	networkClient func() (dockerNetworks, error)

	// ports holds the host ports Init's containers publish until each starts.
	ports hostPorts
	// starting, when set, is told which container is about to start. Tests use
	// it to see what the agent holds at that moment.
	starting func(container string)

	// minioPassword is the MinIO root password generated for this run.
	minioPassword    string
	minioNewStore    bool
	minioCustodyRoot string
	// minioContainerUser is the UID:GID MinIO runs as, measured by
	// chooseMinIOContainerUser so its files land as the agent's host user.
	minioContainerUser string

	// gcsCredentialsHostFile is the projected copy of the configured GCS
	// service-account key that the gateway container mounts.
	gcsCredentialsHostFile string

	// composedEndpoints are the service's dependencies as the gateway container
	// reaches them, delivered as SOS_COMPOSED_ENDPOINTS: the only non-public
	// destinations a binding may name.
	composedEndpoints []string
}

func NewRuntime() *Runtime {
	service := NewService()
	return &Runtime{
		DefaultRuntime: services.NewDefaultRuntime(service.Runtime),
		Service:        service,
	}
}

func (s *Runtime) Load(ctx context.Context, req *runtimev1.LoadRequest) (*runtimev1.LoadResponse, error) {
	defer s.Wool.Catch()
	return s.Runtime.LoadService(ctx, req, services.RuntimeLoad{
		Settings:     s.Settings,
		Requirements: requirements,
		ResolveEndpoints: func(ctx context.Context, endpoints []*basev1.Endpoint) error {
			endpoint, err := resolveServingGRPCEndpoint(ctx, endpoints)
			if err != nil {
				return s.Wool.Wrapf(err, "cannot find grpc endpoint")
			}
			s.GrpcEndpoint = endpoint
			s.TenantStoreEndpoint = resolveTenantStoreEndpoint(ctx, endpoints)
			return nil
		},
	})
}

// runsLocalMinIO reports whether the agent should stand up a MinIO backend for
// the gateway. A deployed environment names a cloud backend and reaches it
// directly, so no MinIO is started.
func (s *Runtime) runsLocalMinIO() bool {
	return s.conf.backend == "" || s.conf.backend == "minio"
}

func (s *Runtime) Init(ctx context.Context, req *runtimev1.InitRequest) (*runtimev1.InitResponse, error) {
	defer s.Wool.Catch()
	ctx = s.Wool.Inject(ctx)

	s.Runtime.LogInitRequest(req)
	s.Runtime.WithContext(req.GetRuntimeContext())
	// Init starts both containers itself, whatever a Stop before it left.
	s.stopped = false
	s.NetworkMappings = req.ProposedNetworkMappings
	s.composedEndpoints = composedEndpoints(ctx, req.GetDependenciesNetworkMappings())

	w := s.Wool.In("runtime::init")
	configuration := req.GetConfiguration()

	net, err := resources.FindNetworkMapping(ctx, s.NetworkMappings, s.GrpcEndpoint)
	if err != nil {
		return s.Runtime.InitError(err)
	}
	instance, err := resources.FindNetworkInstanceInNetworkMappings(ctx, s.NetworkMappings, s.GrpcEndpoint, s.Runtime.NetworkAccess())
	if err != nil {
		return s.Runtime.InitError(err)
	}

	// Before anything else that takes time or a port: the run let go of this
	// service's ports to call Init, and the gateway that binds its own starts
	// last. See hostPorts.
	s.ports.claim(uint16(instance.Port))
	defer s.ports.releaseAll()
	if s.TenantStoreEndpoint != nil {
		// The run released this one with it; minioPort reports a missing mapping.
		if store, storeErr := resources.FindNetworkInstanceInNetworkMappings(ctx, s.NetworkMappings, s.TenantStoreEndpoint, resources.NewNativeNetworkAccess()); storeErr == nil {
			s.ports.claim(uint16(store.GetPort()))
		}
	}

	if err = s.LoadConfiguration(ctx, configuration); err != nil {
		return s.Runtime.InitError(err)
	}

	image, local, err := effectiveGatewayImage(ctx)
	if err != nil {
		return s.Runtime.InitError(err)
	}
	if local && os.Getenv("CODEFLY_LOCAL_SOURCE_BRANCH") != "" {
		// Bind the local run to the image currently behind its tag. A missing
		// image fails here before MinIO starts or Docker can pull a registry tag.
		id, err := sbom.LocalImageID(ctx, image.FullName())
		if err != nil {
			return s.Runtime.InitError(err)
		}
		image = &resources.DockerImage{Name: id}
	}

	// Project credentials before any container exists: a missing or unreadable
	// key file must fail with its own cause rather than as a gateway that comes
	// up and cannot authenticate.
	if err = s.projectGCSCredentials(); err != nil {
		return s.Runtime.InitError(err)
	}

	if s.TenantStoreEndpoint != nil && !s.runsLocalMinIO() {
		return s.Runtime.InitError(w.NewError("endpoint %q serves the local MinIO, and backend %q runs none", tenantStoreEndpointName, s.conf.backend))
	}
	if s.runsLocalMinIO() {
		release, startErr := s.startLocalMinIOWithRelease(ctx)
		if startErr != nil {
			err = startErr
			if errors.Is(err, errMinIOCustody) {
				return s.Runtime.InitError(err)
			}
			s.rollbackInit(ctx)
			return s.Runtime.InitError(err)
		}
		defer release() // Serialize the whole MinIO/gateway initialization, including rollback.
	}

	s.gatewayToken, err = s.resolveGatewayToken()
	if err != nil {
		s.rollbackInit(ctx)
		return s.Runtime.InitError(err)
	}

	if err = s.startGateway(ctx, uint16(instance.Port), image); err != nil {
		s.rollbackInit(ctx)
		return s.Runtime.InitError(err)
	}

	for _, inst := range net.Instances {
		conf, errConn := s.CreateConnectionConfiguration(ctx, configuration, inst)
		if errConn != nil {
			return s.Runtime.InitError(errConn)
		}
		s.Runtime.RuntimeConfigurations = append(s.Runtime.RuntimeConfigurations, conf)
	}

	w.Debug("init successful")
	return s.Runtime.InitResponse()
}

// resolveGatewayToken returns the bearer the gateway will enforce and consumers
// will present. A configured token is honored so an operator who pins one is not
// silently overridden; otherwise a fresh one is generated per run, which is what
// stands between the all-interface published port and bucket-wide
// read/write/delete/presign, and which revokes every token a previous run handed
// out.
//
// Generating a new token changes the gateway container's environment, and
// dockerrun fingerprints the environment, so each run deliberately recreates the
// container rather than reattaching to the previous one. Making the token stable
// to recover that reattach would silently give up the revocation property.
func (s *Runtime) resolveGatewayToken() (string, error) {
	if s.conf.authToken != "" {
		return s.conf.authToken, nil
	}
	return callertoken.Generate()
}

var errMinIOCustody = errors.New("MinIO custody preflight failed")

// startLocalMinIO validates durable custody before core can replace a container.
// Only an explicit first bootstrap may create the bucket.
func (s *Runtime) startLocalMinIO(ctx context.Context) error {
	release, err := s.startLocalMinIOWithRelease(ctx)
	if err == nil {
		release()
	}
	return err
}

func (s *Runtime) startLocalMinIOWithRelease(ctx context.Context) (unlock func(), result error) {
	data, release, err := s.prepareMinIOData(ctx)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", errMinIOCustody, err)
	}
	defer func() {
		if result != nil {
			release()
		}
	}()
	port, err := s.minioPort(ctx)
	if err != nil {
		return nil, s.Wool.Wrapf(err, "cannot allocate minio port")
	}
	s.minioHostPort = port
	// A failure before the container starts leaves the port to nobody.
	defer s.ports.handOver(port)

	password, err := callertoken.Generate()
	if err != nil {
		return nil, s.Wool.Wrapf(err, "cannot generate minio credentials")
	}
	s.minioPassword = password

	runner, err := dockerrun.NewDockerHeadlessEnvironment(ctx, minioImage, s.UniqueWithWorkspace()+"-minio")
	if err != nil {
		return nil, s.Wool.Wrapf(err, "cannot create minio environment")
	}
	// Own the environment before starting it: a container that is created and
	// then exits still has to be removed, and only Shutdown does that.
	s.minioEnv = runner
	if err := runner.WithServiceIdentity(s.Identity); err != nil {
		return nil, s.Wool.Wrapf(err, "cannot bind minio parent service")
	}
	runner.WithOutput(os.Stdout)
	// The published port is for the agent alone (bucket bootstrap, below) and an
	// operator's recovery tools, so it stays on core's loopback default. The
	// gateway never dials it: see joinMinIONetwork.
	runner.WithPortMapping(ctx, s.minioHostPort, minioContainerPort)
	if s.TenantStoreEndpoint != nil {
		// Declared as a tenant store: dependents in their own containers reach
		// it through host.docker.internal, which is the bridge gateway on
		// Linux, so — as for the gateway — the port is published on all
		// interfaces, and the per-run root key is what guards it.
		runner.WithPublicPorts()
	}
	runner.WithEnvironmentVariables(ctx,
		resources.Env("MINIO_ROOT_USER", localMinioUser),
		resources.Env("MINIO_ROOT_PASSWORD", s.minioPassword),
	)
	// The agent owns the private bind directory, so MinIO runs as the container
	// user prepareMinIOData measured to write as the agent's host user. Image
	// default root would leave nested files owned by host root under a rootful
	// daemon, making backup, recovery and disposable-test cleanup fail for the
	// agent user. Core fingerprints User, so a changed mapping recreates the
	// container rather than reusing one that writes as someone else.
	runner.WithUser(s.minioContainerUser)
	runner.WithMount(data, "/data")
	runner.WithCommand("server", "/data")
	if err = s.startContainer(ctx, "minio", runner, s.minioHostPort); err != nil {
		return nil, s.Wool.Wrapf(err, "cannot start minio")
	}
	minioID, err := runner.ContainerID()
	if err != nil {
		return nil, s.Wool.Wrapf(err, "cannot identify minio container")
	}
	if err = s.joinMinIONetwork(ctx, minioID, minioNetworkAlias); err != nil {
		return nil, s.Wool.Wrapf(err, "cannot attach minio to the service network")
	}

	// The agent reaches MinIO on the host; the gateway reaches the same store by
	// alias on the service network, at MinIO's own container port.
	s.conf.endpoint = fmt.Sprintf("http://%s:%d", minioNetworkAlias, minioContainerPort)
	s.conf.backend = "minio"
	s.conf.accessKey = localMinioUser
	s.conf.secretKey = s.minioPassword

	if err = s.ensureBucket(ctx); err != nil {
		return nil, err
	}
	if err = s.commitMinIOProvisioning(); err != nil {
		return nil, err
	}
	if s.TenantStoreEndpoint != nil {
		mapping, mapErr := resources.FindNetworkMapping(ctx, s.NetworkMappings, s.TenantStoreEndpoint)
		if mapErr != nil {
			return nil, s.Wool.Wrapf(mapErr, "cannot find the tenant store mapping")
		}
		s.tenantStore = &tenantStore{mapping: mapping, accessKey: localMinioUser, secret: s.minioPassword}
	}
	return release, nil
}

// minioPort is MinIO's host port: the one codefly allocated to the declared
// tenant-store endpoint, so a dependent's mapping names the store itself, or
// otherwise a free loopback port for the agent alone. Either way the agent
// holds it from here until MinIO starts.
//
// The agent picks the second kind itself because the run allocates a port per
// declared endpoint and an agent has no way to ask it for one more. The port
// is held from the moment the kernel names it — never probed, closed and
// hoped for — so it cannot be the gateway's, which Init already holds.
func (s *Runtime) minioPort(ctx context.Context) (uint16, error) {
	if s.TenantStoreEndpoint == nil {
		return s.ports.claimFree()
	}
	instance, err := resources.FindNetworkInstanceInNetworkMappings(ctx, s.NetworkMappings, s.TenantStoreEndpoint, resources.NewNativeNetworkAccess())
	if err != nil {
		return 0, err
	}
	port := uint16(instance.GetPort())
	s.ports.claim(port)
	return port, nil
}

// startContainer gives a container the host port the agent held for it and
// starts it. The release sits here, against the start, because every step
// between the two is time the port belongs to nobody.
func (s *Runtime) startContainer(ctx context.Context, name string, env containerEnvironment, port uint16) error {
	s.ports.handOver(port)
	if s.starting != nil {
		s.starting(name)
	}
	return env.Init(ctx)
}

// ensureBucket creates the configured bucket if it does not yet exist, retrying
// while MinIO finishes coming up.
//
// Succeeding here says nothing about the gateway: the agent reaches MinIO on
// localhost with the root credentials, while the gateway reaches it over the
// service network with whatever credentials it was configured with. Only the
// gateway's own probe, awaited in WaitForReady, establishes that.
func (s *Runtime) ensureBucket(ctx context.Context) error {
	endpoint := fmt.Sprintf("localhost:%d", s.minioHostPort)
	var lastErr error
	for retry := 0; retry < 30; retry++ {
		cl, err := miniogo.New(endpoint, &miniogo.Options{
			Creds:  miniocreds.NewStaticV4(s.conf.accessKey, s.conf.secretKey, ""),
			Secure: false,
		})
		if err == nil {
			exists, existErr := cl.BucketExists(ctx, s.conf.bucket)
			switch {
			case existErr != nil:
				lastErr = existErr
			case exists:
				return nil
			default:
				if !s.minioNewStore {
					return fmt.Errorf("%w: previously provisioned bucket %q is missing; refusing to create an empty replacement", errMinIOCustody, s.conf.bucket)
				}
				if mkErr := cl.MakeBucket(ctx, s.conf.bucket, miniogo.MakeBucketOptions{}); mkErr == nil {
					return nil
				} else {
					lastErr = mkErr
				}
			}
		} else {
			lastErr = err
		}
		time.Sleep(time.Second)
	}
	return s.Wool.Wrapf(lastErr, "minio bucket %q not ready", s.conf.bucket)
}

// projectGCSCredentials makes the configured GCS service-account key available
// to the gateway container. The configured value names a file on this machine —
// relative to the service directory when it is not absolute — and the gateway
// reads it at gcsCredentialsContainerPath.
//
// The key is copied into an invocation-owned directory instead of being mounted
// from where the operator keeps it: the gateway runs as gatewayContainerUser,
// which cannot read a 0600 key owned by the operator. The copy is mode 0444 in a
// 0700 directory, so the container user can read it and — not being its owner,
// and not root — cannot write to it, while no other host user can reach it. The
// gateway therefore never has a path to the operator's file.
func (s *Runtime) projectGCSCredentials() error {
	if s.conf.backend != "gcs" {
		return nil
	}
	if s.conf.gcsCredentialsFile == "" {
		return s.Wool.NewError("backend gcs has no usable credentials for a local run: set SOS_GCS_CREDENTIALS_FILE in the object-storage configuration to a service-account JSON key on this machine. Application Default Credentials and Workload Identity are deployment-only modes — the gateway container inherits no host identity")
	}

	source := s.conf.gcsCredentialsFile
	if !filepath.IsAbs(source) {
		source = filepath.Join(s.Location, source)
	}
	info, err := os.Stat(source)
	if err != nil {
		return s.Wool.Wrapf(err, "cannot use SOS_GCS_CREDENTIALS_FILE %q", source)
	}
	if !info.Mode().IsRegular() {
		return s.Wool.NewError("SOS_GCS_CREDENTIALS_FILE %q is not a regular file", source)
	}
	key, err := os.ReadFile(source)
	if err != nil {
		return s.Wool.Wrapf(err, "cannot read SOS_GCS_CREDENTIALS_FILE %q", source)
	}
	if !json.Valid(key) {
		return s.Wool.NewError("SOS_GCS_CREDENTIALS_FILE %q is not valid JSON: the gateway cannot open a GCS client from it and would exit at startup", source)
	}

	dir := s.projectedCredentialsDir()
	if err = os.RemoveAll(dir); err != nil {
		return s.Wool.Wrapf(err, "cannot reset credential projection")
	}
	if err = os.MkdirAll(dir, 0o700); err != nil {
		return s.Wool.Wrapf(err, "cannot create credential projection")
	}
	// The file name carries the key's digest so that replacing the key changes
	// the mount source. dockerrun fingerprints mounts and reuses a container
	// whose fingerprint is unchanged, so a fixed name would leave a running
	// gateway serving the superseded key while the host copy showed the new one.
	// A generated gateway token already changes the environment every run and
	// would mask this, but resolveGatewayToken honors a token the operator pins:
	// with a pinned token the mount source is the only thing that still moves
	// when the key is rotated.
	digest := sha256.Sum256(key)
	projected := filepath.Join(dir, fmt.Sprintf("%x-%s", digest[:6], filepath.Base(gcsCredentialsContainerPath)))
	if err = os.WriteFile(projected, key, 0o444); err != nil {
		return s.Wool.Wrapf(err, "cannot project gcs credentials")
	}
	// WriteFile's mode is masked by the process umask, and the container user is
	// not the file's owner: under a umask that clears the other-read bit the
	// gateway could not read its own credential. Chmod is not masked.
	if err = os.Chmod(projected, 0o444); err != nil {
		return s.Wool.Wrapf(err, "cannot restrict projected gcs credentials")
	}
	s.gcsCredentialsHostFile = projected
	return nil
}

// projectedCredentialsDir is where this service's projected credentials live.
func (s *Runtime) projectedCredentialsDir() string {
	return filepath.Join(resources.CodeflyHomeDir(), "runtime-credentials", s.UniqueWithWorkspace())
}

// discardProjectedCredentials removes the projected copy from the host.
func (s *Runtime) discardProjectedCredentials() {
	if s.gcsCredentialsHostFile == "" {
		return
	}
	_ = os.RemoveAll(s.projectedCredentialsDir())
	s.gcsCredentialsHostFile = ""
}

// teardown releases everything the Runtime owns, running every step even when
// an earlier one fails: a gateway that cannot be shut down must not strand the
// MinIO container, and neither may leave the projected credential on disk. An
// environment that fails to shut down keeps its reference so a later attempt
// can retry it.
func (s *Runtime) teardown(ctx context.Context) error {
	var errs []error
	if s.gatewayEnv != nil {
		if err := s.gatewayEnv.Shutdown(ctx); err != nil {
			errs = append(errs, s.Wool.Wrapf(err, "cannot shut down gateway"))
		} else {
			s.gatewayEnv = nil
		}
	}
	if s.minioEnv != nil {
		if err := s.minioEnv.Shutdown(ctx); err != nil {
			errs = append(errs, s.Wool.Wrapf(err, "cannot shut down minio"))
		} else {
			s.minioEnv = nil
		}
	}
	// Last, so it runs once the containers that used it are gone.
	if err := s.removeMinIONetwork(ctx); err != nil {
		errs = append(errs, s.Wool.Wrapf(err, "cannot remove the service network"))
	}
	s.discardProjectedCredentials()
	return errors.Join(errs...)
}

// rollbackInit releases what Init already owns after a failed startup. The
// startup error is what the caller reports, so a teardown failure is logged
// rather than substituted for it.
func (s *Runtime) rollbackInit(ctx context.Context) {
	if err := s.teardown(ctx); err != nil {
		s.Wool.Warn("cannot fully roll back after failed init", wool.ErrField(err))
	}
}

// startGateway runs the gateway container, mapping the assigned host port onto
// the gateway's listen port and pointing it at the resolved backend.
func (s *Runtime) startGateway(ctx context.Context, hostPort uint16, image *resources.DockerImage) error {
	runner, err := dockerrun.NewDockerHeadlessEnvironment(ctx, image, s.UniqueWithWorkspace()+"-gateway")
	if err != nil {
		return s.Wool.Wrapf(err, "cannot create gateway environment")
	}
	// Own the environment before starting it: a container that is created and
	// then exits still has to be removed, and only Shutdown does that.
	s.gatewayEnv = runner
	if err := runner.WithServiceIdentity(s.Identity); err != nil {
		return s.Wool.Wrapf(err, "cannot bind gateway parent service")
	}
	runner.WithOutput(os.Stdout)
	runner.WithUser(gatewayContainerUser)
	runner.WithPortMapping(ctx, hostPort, gatewayContainerPort)
	// Consumers running in their own container reach the gateway through
	// host.docker.internal (the Container network instance the agent advertises),
	// which resolves to the bridge gateway on Linux — unreachable if the port is
	// bound only to 127.0.0.1. Publish on all interfaces, as MinIO does; what
	// makes that safe is SOS_AUTH_TOKEN below, not the binding.
	runner.WithPublicPorts()
	envs := []*resources.EnvironmentVariable{
		resources.Env("SOS_LISTEN", fmt.Sprintf(":%d", gatewayContainerPort)),
		resources.Env("SOS_BACKEND", s.conf.backend),
		resources.Env("SOS_BUCKET", s.conf.bucket),
		resources.Env("SOS_REGION", s.conf.region),
		resources.Env("SOS_AUTH_TOKEN", s.gatewayToken),
	}
	if s.conf.endpoint != "" {
		envs = append(envs, resources.Env("SOS_ENDPOINT", s.conf.endpoint))
	}
	if s.conf.prefix != "" {
		envs = append(envs, resources.Env("SOS_PREFIX", s.conf.prefix))
	}
	if s.conf.accessKey != "" {
		envs = append(envs,
			resources.Env("SOS_ACCESS_KEY", s.conf.accessKey),
			resources.Env("SOS_SECRET_KEY", s.conf.secretKey),
		)
	}
	// The configured key file lives on the host, so the gateway is given the
	// projected copy and the container path it appears at — never the host path,
	// which does not exist inside the container.
	if s.gcsCredentialsHostFile != "" {
		runner.WithMount(s.gcsCredentialsHostFile, gcsCredentialsContainerPath)
		envs = append(envs, resources.Env("SOS_GCS_CREDENTIALS_FILE", gcsCredentialsContainerPath))
	}
	// The account name is not a credential; the shared key that pairs with it has
	// no local delivery path, so an azure backend only authenticates deployed.
	if s.conf.azureAccount != "" {
		envs = append(envs, resources.Env("SOS_AZURE_ACCOUNT", s.conf.azureAccount))
	}
	if len(s.composedEndpoints) > 0 {
		envs = append(envs, resources.Env("SOS_COMPOSED_ENDPOINTS", strings.Join(s.composedEndpoints, ",")))
	}
	scoped, err := scopedEnvironment(s.Settings)
	if err != nil {
		return s.Wool.Wrapf(err, "cannot configure scoped sessions")
	}
	envs = append(envs, scoped...)
	runner.WithEnvironmentVariables(ctx, envs...)
	if err = s.startContainer(ctx, "gateway", runner, hostPort); err != nil {
		return s.Wool.Wrapf(err, "cannot start gateway")
	}
	// A local MinIO is reached only on the service network. The gateway joins it
	// after starting, so its first backend probe can precede the attach; the
	// readiness wait in Start covers the next one.
	if s.minioNetwork != "" {
		gatewayID, idErr := runner.ContainerID()
		if idErr != nil {
			return s.Wool.Wrapf(idErr, "cannot identify gateway container")
		}
		if err = s.joinMinIONetwork(ctx, gatewayID); err != nil {
			return s.Wool.Wrapf(err, "cannot attach gateway to the service network")
		}
	}
	return nil
}

// composedEndpoints lists each dependency endpoint codefly resolved for this
// service, as a container reaches it — the gateway runs in one. These are the
// endpoints a binding may name although they are not public; nothing else is
// added, so a service with no dependency admits none.
func composedEndpoints(ctx context.Context, mappings []*basev1.NetworkMapping) []string {
	var out []string
	for _, mapping := range mappings {
		instance := resources.FilterNetworkInstance(ctx, mapping.GetInstances(), resources.NewContainerNetworkAccess())
		// Hostname is the bare host; core's Host already carries the port.
		if instance != nil && instance.GetHostname() != "" && instance.GetPort() != 0 {
			out = append(out, net.JoinHostPort(instance.GetHostname(), strconv.Itoa(int(instance.GetPort()))))
		}
	}
	return out
}

func (s *Runtime) Start(ctx context.Context, req *runtimev1.StartRequest) (*runtimev1.StartResponse, error) {
	defer s.Wool.Catch()
	ctx = s.Wool.Inject(ctx)
	if err := s.resume(ctx); err != nil {
		return s.Runtime.StartError(err)
	}
	if err := s.WaitForReady(ctx); err != nil {
		return s.Runtime.StartError(err)
	}
	return s.Runtime.StartResponse()
}

// WaitForReady polls the gateway's Ready RPC until it reports access to its
// backend. Capabilities is deliberately not used: it answers from a static
// feature table, so it succeeds against a gateway whose store is unreachable or
// whose credentials are refused.
//
// The gateway is addressed through the NATIVE network view. The agent is a host
// process whatever runtime context the service itself was given, and a
// container-only name resolves to nothing from here.
func (s *Runtime) WaitForReady(ctx context.Context) error {
	instance, err := resources.FindNetworkInstanceInNetworkMappings(ctx, s.NetworkMappings, s.GrpcEndpoint, resources.NewNativeNetworkAccess())
	if err != nil {
		return s.Wool.Wrapf(err, "cannot find network instance")
	}
	address := instance.Address
	s.Wool.Debug("waiting for object-storage gateway", wool.Field("address", address))

	conn, err := grpc.NewClient(address,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		callertoken.DialOption(s.gatewayToken))
	if err != nil {
		return s.Wool.Wrapf(err, "cannot create gateway client for %s", address)
	}
	defer func() { _ = conn.Close() }()
	client := storagev1.NewObjectStorageClient(conn)

	start := time.Now()
	budget, cancel := context.WithTimeout(ctx, readinessBudget)
	defer cancel()
	ticker := time.NewTicker(readinessPollInterval)
	defer ticker.Stop()

	lastErr := "no attempt completed"
poll:
	for {
		// Stop rather than start a probe the budget cannot see through: a
		// truncated attempt reports this deadline and buries the cause the last
		// full attempt established.
		if deadline, ok := budget.Deadline(); ok && time.Until(deadline) < readinessProbeTimeout {
			break
		}

		attempt, attemptCancel := context.WithTimeout(budget, readinessProbeTimeout)
		res, callErr := client.Ready(attempt, &storagev1.ReadyRequest{})
		attemptCancel()

		switch {
		case callErr != nil:
			// A rejected credential is not a gateway that is still coming up:
			// retrying cannot change the answer, and spending the budget on it
			// reports the failure as backend readiness instead of as the
			// mismatched token it is.
			if status.Code(callErr) == codes.Unauthenticated {
				return s.Wool.Wrapf(callErr, "object-storage gateway rejected the agent's credential")
			}
			lastErr = callErr.Error()
		case res.GetReady():
			return nil
		default:
			lastErr = fmt.Sprintf("%s: %s", res.GetCode(), res.GetDetail())
		}

		select {
		case <-budget.Done():
			break poll
		case <-ticker.C:
		}
	}
	return s.Wool.NewError("object-storage gateway at %s not ready after %s: %s",
		address, time.Since(start).Round(time.Millisecond), lastErr)
}

// Stop stops the gateway and the local MinIO, and keeps them.
//
// It is the whole of what a run that ends in order asks of this agent:
// `codefly run service` sends Stop and never Destroy. Answering it without
// stopping anything left both containers serving, on their network, after
// every such run. The gateway goes first, so nothing is served from a store
// that is going away.
//
// Nothing is removed here. The containers stay for the next run of the same
// scope to find by name, their network stays because a stopped container whose
// network is gone can never start again, and the MinIO data is not Stop's to
// touch at all; removing the containers and the network is Destroy's (and, for
// a run nobody runs again, the caller's). Every step runs even when an earlier
// one fails, as in teardown.
func (s *Runtime) Stop(ctx context.Context, req *runtimev1.StopRequest) (*runtimev1.StopResponse, error) {
	defer s.Wool.Catch()
	ctx = s.Wool.Inject(ctx)
	var errs []error
	if s.gatewayEnv != nil {
		s.stopped = true
		if err := s.gatewayEnv.Stop(ctx); err != nil {
			errs = append(errs, s.Wool.Wrapf(err, "cannot stop gateway"))
		}
	}
	if s.minioEnv != nil {
		s.stopped = true
		if err := s.minioEnv.Stop(ctx); err != nil {
			errs = append(errs, s.Wool.Wrapf(err, "cannot stop minio"))
		}
	}
	if err := errors.Join(errs...); err != nil {
		return s.Runtime.StopError(err)
	}
	return s.Runtime.StopResponse()
}

// resume starts again the containers Stop stopped: MinIO before the gateway
// that dials it. A service restarts inside a run, and a caller may send Start
// alone then. After Init, which starts both, it does nothing.
func (s *Runtime) resume(ctx context.Context) error {
	if !s.stopped {
		return nil
	}
	if s.minioEnv != nil {
		if err := s.minioEnv.Init(ctx); err != nil {
			return s.Wool.Wrapf(err, "cannot start minio again")
		}
	}
	if s.gatewayEnv != nil {
		if err := s.gatewayEnv.Init(ctx); err != nil {
			return s.Wool.Wrapf(err, "cannot start gateway again")
		}
	}
	s.stopped = false
	return nil
}

func (s *Runtime) Destroy(ctx context.Context, req *runtimev1.DestroyRequest) (*runtimev1.DestroyResponse, error) {
	defer s.Wool.Catch()
	ctx = s.Wool.Inject(ctx)
	if err := s.teardown(ctx); err != nil {
		return s.Runtime.DestroyError(err)
	}
	return s.Runtime.DestroyResponse()
}

func (s *Runtime) Test(ctx context.Context, req *runtimev1.TestRequest) (*runtimev1.TestResponse, error) {
	// A RUN-LEVEL verdict, stated. This agent ships no tests of its own -- it
	// runs a datastore -- so the honest run is zero tests and zero failures,
	// which is what the status-only answer always meant. It has to be said:
	// core's helpers fill the counts but leave Result nil, and the CLI promotes
	// nothing to a pass -- only an explicit TestRunResult_PASSED is one
	// (cli pkg/testrun/verdict.go); UNKNOWN is refused by name.
	response, err := s.Runtime.TestResponseWithResults(0, 0, 0, 0, 0, nil, nil)
	if err != nil {
		return nil, err
	}
	response.Result = &runtimev1.TestRunResult{
		State:   runtimev1.TestRunResult_PASSED,
		Message: "this agent ships no tests of its own: zero run, zero failed",
	}
	return response, nil
}
