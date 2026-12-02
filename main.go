// Command object-storage is the codefly service agent that runs the
// object-storage gateway as a real service: a container speaking the
// codefly/storage/v1 gRPC contract, backed by MinIO locally and a cloud object
// store (S3/GCS/Azure) when deployed. Consumers depend on it as a gRPC service
// and never link a cloud SDK — the gateway absorbs every backend difference.
//
// The agent mirrors the shape of the other codefly infrastructure agents
// (e.g. postgres): a Service advertises its configuration surface, a Runtime
// brings the containers up for `codefly run` and tests, and a Builder emits the
// Kubernetes deployment. Locally the Runtime also starts a MinIO container and
// points the gateway at it — "test on MinIO, ship on S3", decided by config.
package main

import (
	"context"
	"embed"
	"encoding/json"
	"fmt"
	"os"
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/codefly-dev/core/agents"
	"github.com/codefly-dev/core/agents/contract"
	"github.com/codefly-dev/core/agents/services"
	"github.com/codefly-dev/core/builders"
	basev1 "github.com/codefly-dev/core/generated/go/codefly/base/v1"
	agentv1 "github.com/codefly-dev/core/generated/go/codefly/services/agent/v1"
	"github.com/codefly-dev/core/resources"
	runnersbase "github.com/codefly-dev/core/runners/base"
	"github.com/codefly-dev/core/shared"
	"github.com/codefly-dev/core/standards"
	"github.com/codefly-dev/core/templates"
)

// agent is loaded from the embedded agent.codefly.yaml (name + version).
var agent = shared.Must(resources.LoadFromFs[resources.Agent](shared.Embed(infoFS)))

var requirements = builders.NewDependencies(agent.Name,
	builders.NewDependency("service.codefly.yaml"),
)

// gatewayImage is the object-storage gateway container the agent runs, pinned
// to the digest gateway-image.json records. A tag serves whatever was pushed to
// it last, so an agent naming one runs — and reports evidence for — an image
// nobody checked was the one built for this version.
//
// The digest is recorded by publishing the image before the release tag exists;
// release.yml then creates the consumer-resolvable tags from it and refuses a
// digest that was not built for the version being released.
// SOS_GATEWAY_IMAGE overrides it (tests use a locally-built image).
var gatewayImage = shared.Must(resources.ParseImageLock(gatewayImageLockJSON, "service-object-storage"))

// gatewayImageOverrideEnv names a locally built gateway image to run instead of
// the published one.
const gatewayImageOverrideEnv = "SOS_GATEWAY_IMAGE"

// effectiveGatewayImage resolves the gateway image the agent actually runs, and
// reports whether it came from the override. An override is built locally and
// never pushed, so it is reachable through the Docker daemon rather than a
// registry and carries the single platform the daemon holds.
func effectiveGatewayImage(ctx context.Context) (*resources.DockerImage, bool, error) {
	if override := os.Getenv(gatewayImageOverrideEnv); override != "" {
		return &resources.DockerImage{Name: override}, true, nil
	}
	if branch := os.Getenv("CODEFLY_LOCAL_SOURCE_BRANCH"); branch != "" {
		image, err := selectedGatewayImage(ctx)
		return image, true, err
	}
	return gatewayImage, false, nil
}

// minioImage backs the gateway for local and test runs. Deployed environments
// name a cloud backend instead and never start MinIO.
//
// The release is pinned and custody depends on it: the agent keeps its ownership
// marker at .codefly-custody.json in the drive root MinIO serves, and this
// release leaves entries it does not recognize alone. A bump has to re-verify
// that — a MinIO that prunes or rejects unknown entries at the drive root would
// turn a healthy store into a missing-marker refusal.
//
// The image is MinIO built unmodified from its public AGPL-3.0 source by this
// repository (images/minio/Dockerfile, published by publish-minio-image.yml) and
// pinned to the digest minio-image.json records. MinIO's own registries closed
// anonymous pulls — Docker Hub `minio/minio` first, then quay.io/minio/minio on
// 2026-09-24 — so a pin on any of them stops every run that starts MinIO.
var minioImage = shared.Must(parseMinioImageLock(minioImageLockJSON))

// minioImageLock is the recorded identity of the MinIO image: where it is
// published, its digest, and the upstream release and commit it was built from.
type minioImageLock struct {
	Name     string `json:"name"`
	Digest   string `json:"digest"`
	Source   string `json:"source"`
	Release  string `json:"release"`
	Revision string `json:"revision"`
}

func parseMinioImageLock(content []byte) (*resources.DockerImage, error) {
	var lock minioImageLock
	if err := json.Unmarshal(content, &lock); err != nil {
		return nil, fmt.Errorf("parse minio image lock: %w", err)
	}
	if lock.Name == "" {
		return nil, fmt.Errorf("minio image name is required")
	}
	if !resources.IsSHA256Digest(lock.Digest) {
		return nil, fmt.Errorf("minio image digest %q must be a sha256 digest", lock.Digest)
	}
	if !strings.HasPrefix(lock.Release, "RELEASE.") {
		return nil, fmt.Errorf("minio image release %q must name an upstream RELEASE tag", lock.Release)
	}
	// The digest decides what runs; the tag only carries the release label.
	return &resources.DockerImage{Name: lock.Name, Tag: lock.Release, Digest: lock.Digest}, nil
}

// Settings are the service.codefly.yaml knobs. Local runs need none — the
// defaults stand up a MinIO-backed gateway. Deployed runs name a cloud backend
// and its bucket; credentials arrive as runtime configuration, never here.
type Settings struct {
	// Backend selects the object store: empty means the local MinIO default.
	// A deployed environment sets "s3", "gcs", or "azure".
	Backend string `yaml:"backend"`
	// Bucket is the container objects live in. Defaults to "documents".
	Bucket string `yaml:"bucket"`
	// Region is the backend region (S3/GCS). Defaults to us-east-1.
	Region string `yaml:"region"`
	// Prefix confines the gateway to one key prefix inside Bucket, so a
	// consumer can be handed a shared, provisioned bucket. Empty is the whole
	// bucket.
	Prefix string `yaml:"prefix"`
	// ScopedSessions is whether the gateway runs calls under storage sessions
	// confined to one scope: "off" (the default; nothing changes), "allow" (a
	// call may name a scope) or "require" (a call must). Only the local MinIO
	// has a qualified issuer: on any other backend the gateway refuses to
	// start with it on, and a deployment refuses to render it.
	ScopedSessions string `yaml:"scoped-sessions"`
	// ScopedGrants are the bases and modes the consumer may ask sessions for.
	ScopedGrants []ScopedGrant `yaml:"scoped-grants"`
	// ScopedPresign lets a URL be signed by a scope's session (the opt-in
	// direct mode). Without it a scoped presign is refused.
	ScopedPresign bool `yaml:"scoped-presign"`
}

// resolved holds the effective configuration after defaults and runtime
// configuration are applied.
type resolved struct {
	backend   string
	bucket    string
	region    string
	prefix    string
	endpoint  string
	accessKey string
	secretKey string
	// gcsCredentialsFile names a GCS service-account key. A local run reads it
	// as a path on the operator's machine and the Runtime projects it into the
	// gateway container. A deployment does not read it at all: nothing in the
	// emitted manifest mounts a key, so Builder.Deploy rejects a configured
	// path rather than render one the pod cannot open.
	gcsCredentialsFile string
	azureAccount       string
	authToken          string
}

type Service struct {
	*services.Base
	*Settings

	conf resolved

	// gatewayToken is the bearer every caller must present to the gateway. The
	// Runtime generates one per run and hands it to consumers through the
	// configuration channel as a secret value — never inside the connection
	// string. It lives outside resolved because LoadConfiguration rebuilds
	// resolved from the incoming configuration on every call.
	gatewayToken string

	GrpcEndpoint *basev1.Endpoint
	// TenantStoreEndpoint is the declared tenant-store endpoint, nil when not declared.
	TenantStoreEndpoint *basev1.Endpoint
	// tenantStore is what a dependent needs to bind the local MinIO, set once
	// the Runtime has started it behind TenantStoreEndpoint.
	tenantStore *tenantStore
}

// tenantStore is the local MinIO as a dependent reaches it: the mapping of
// the tenant-store endpoint and the per-run root key of a throwaway store.
// Dependents already hold the gateway token, which grants bucket-wide
// read/write/delete on the same store, so the key grants nothing new.
type tenantStore struct {
	mapping           *basev1.NetworkMapping
	accessKey, secret string
}

func NewService() *Service {
	return &Service{
		Base:     services.NewServiceBase(context.Background(), agent.Of(resources.ServiceAgent)),
		Settings: &Settings{},
	}
}

func (s *Service) GetAgentInformation(ctx context.Context, _ *agentv1.AgentInformationRequest) (*agentv1.AgentInformation, error) {
	readme, err := templates.ApplyTemplateFrom(ctx, shared.Embed(readmeFS), "templates/agent/README.md", s.Information)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	advertisement := services.Advertisement{
		Backends:      runnersbase.BackendSupport{Docker: true},
		ReadMe:        readme,
		UsageContract: usageContract,
		Config: []*agentv1.ConfigurationValueDetail{
			{
				Name: "object-storage", Description: "object-storage gateway endpoint",
				Fields: []*agentv1.ConfigurationValueInformation{
					{Name: "connection", Description: "grpc connection string"},
					{Name: "endpoint", Description: "host:port of the gRPC endpoint"},
					{Name: "token", Description: "bearer sent as the x-codefly-token grpc metadata header"},
					{Name: "minio_endpoint", Description: "local runs with a `minio` endpoint only: http origin of the local MinIO, a tenant store to bind"},
					{Name: "minio_access_key", Description: "local runs with a `minio` endpoint only: the local MinIO's access key"},
					{Name: "minio_secret_key", Description: "local runs with a `minio` endpoint only: the local MinIO's per-run secret key"},
				},
			},
		},
	}.Build()
	// The deployment path is core's DeployKustomize, which judges dependency
	// edges with the request's composition provenance on this core; the host
	// requires the live advertisement, not the linked core version.
	advertisement.Contract = contract.Current()
	advertisement.Contract.Capabilities = append(advertisement.Contract.Capabilities, contract.DeploymentCompositionProvenance)
	return advertisement, nil
}

// resolveServingGRPCEndpoint selects the single gRPC endpoint the agent binds
// its runtime and deployment to.
func resolveServingGRPCEndpoint(ctx context.Context, endpoints []*basev1.Endpoint) (*basev1.Endpoint, error) {
	grpc := resources.FindEndpointsByAPI(ctx, standards.GRPC, endpoints)
	if len(grpc) == 0 {
		return nil, fmt.Errorf("no grpc endpoint found")
	}
	return grpc[0], nil
}

// tenantStoreEndpointName is the optional endpoint through which a service
// offers its local MinIO's S3 API to the services that depend on it — a
// tenant store a bound call can read, for a local proof. Declaring it is the
// opt-in; without it the MinIO stays private to the gateway.
const tenantStoreEndpointName = "minio"

// resolveTenantStoreEndpoint returns the declared tenant-store endpoint, or nil.
func resolveTenantStoreEndpoint(ctx context.Context, endpoints []*basev1.Endpoint) *basev1.Endpoint {
	for _, endpoint := range resources.FindEndpointsByAPI(ctx, standards.TCP, endpoints) {
		if endpoint.GetName() == tenantStoreEndpointName {
			return endpoint
		}
	}
	return nil
}

// LoadConfiguration resolves the effective backend configuration. Settings are
// the local defaults; runtime configuration (deployed credentials and endpoint)
// takes precedence.
func (s *Service) LoadConfiguration(ctx context.Context, conf *basev1.Configuration) error {
	r := resolved{
		backend: s.Backend,
		bucket:  s.Bucket,
		region:  s.Region,
		prefix:  s.Prefix,
	}
	if r.bucket == "" {
		r.bucket = "documents"
	}
	if r.region == "" {
		r.region = "us-east-1"
	}
	if conf != nil {
		for key, dst := range map[string]*string{
			"SOS_BACKEND":              &r.backend,
			"SOS_BUCKET":               &r.bucket,
			"SOS_REGION":               &r.region,
			"SOS_PREFIX":               &r.prefix,
			"SOS_ENDPOINT":             &r.endpoint,
			"SOS_ACCESS_KEY":           &r.accessKey,
			"SOS_SECRET_KEY":           &r.secretKey,
			"SOS_GCS_CREDENTIALS_FILE": &r.gcsCredentialsFile,
			"SOS_AZURE_ACCOUNT":        &r.azureAccount,
			"SOS_AUTH_TOKEN":           &r.authToken,
		} {
			v, err := resources.GetConfigurationValue(ctx, conf, "object-storage", key)
			if err == nil && v != "" {
				*dst = v
			}
		}
	}
	// Normalized at the single boundary where it enters, for the same reason the
	// gateway trims its own env read: a secret carrying a trailing newline would
	// otherwise be handed to consumers in one form and enforced in another.
	r.authToken = strings.TrimSpace(r.authToken)
	// Same boundary, same reason: a path delivered through a YAML block scalar
	// or an env file arrives with a trailing newline. Untrimmed it reaches the
	// gateway as a path that cannot open, and it interpolates a raw newline into
	// the Builder's rejection message; a whitespace-only value would read as a
	// configured path while naming nothing.
	r.gcsCredentialsFile = strings.TrimSpace(r.gcsCredentialsFile)
	r.endpoint = strings.TrimSpace(r.endpoint)
	r.prefix = strings.TrimSpace(r.prefix)
	s.conf = r
	return nil
}

func (s *Service) createConnectionString(address string) string {
	return fmt.Sprintf("grpc://%s", address)
}

func (s *Service) CreateConnectionConfiguration(ctx context.Context, conf *basev1.Configuration, instance *basev1.NetworkInstance) (*basev1.Configuration, error) {
	defer s.Wool.Catch()
	ctx = s.Wool.Inject(ctx)

	if err := s.LoadConfiguration(ctx, conf); err != nil {
		return nil, s.Wool.Wrapf(err, "cannot load configuration")
	}
	values := []*basev1.ConfigurationValue{
		{Key: "connection", Value: s.createConnectionString(instance.Address)},
		{Key: "endpoint", Value: instance.Address},
	}
	// The token travels as its own secret value: putting it in the connection
	// string would leak it into every log line and manifest that carries an
	// endpoint.
	if s.gatewayToken != "" {
		values = append(values, &basev1.ConfigurationValue{Key: "token", Value: s.gatewayToken, Secret: true})
	}
	if s.tenantStore != nil {
		store := resources.FilterNetworkInstance(ctx, s.tenantStore.mapping.GetInstances(), instance.GetAccess())
		if store == nil {
			return nil, s.Wool.NewError("tenant store endpoint has no instance for access %s", instance.GetAccess().GetKind())
		}
		values = append(values,
			&basev1.ConfigurationValue{Key: "minio_endpoint", Value: "http://" + store.GetAddress()},
			&basev1.ConfigurationValue{Key: "minio_access_key", Value: s.tenantStore.accessKey},
			&basev1.ConfigurationValue{Key: "minio_secret_key", Value: s.tenantStore.secret, Secret: true},
		)
	}
	return &basev1.Configuration{
		Origin:         s.Base.Unique(),
		RuntimeContext: resources.RuntimeContextFromInstance(instance),
		Infos: []*basev1.ConfigurationInformation{
			{Name: "object-storage", ConfigurationValues: values},
		},
	}, nil
}

func main() {
	svc := NewService()
	agents.Serve(agents.PluginRegistration{
		Agent:   svc,
		Runtime: NewRuntime(),
		Builder: NewBuilder(),
	})
}

//go:embed agent.codefly.yaml
var infoFS embed.FS

//go:embed gateway-image.json
var gatewayImageLockJSON []byte

//go:embed minio-image.json
var minioImageLockJSON []byte

//go:embed templates/agent
var readmeFS embed.FS

// usageContract is what this agent tells the code that CONSUMES an
// object-storage service it manages (usage.codefly.yaml, codefly/usage/v1). It
// is advertised verbatim; usage_contract_test.go holds it to the contract's own
// rules and to the library it describes.
//
//go:embed usage.codefly.yaml
var usageContract string
