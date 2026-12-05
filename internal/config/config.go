// Package config resolves the server configuration from environment variables.
// The default backend is MinIO: local and test contexts always run against
// MinIO, and only a deployed environment names a cloud backend.
package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/codefly-dev/core/callertoken"
	"github.com/codefly-dev/service-object-storage/internal/backend"
	"github.com/codefly-dev/service-object-storage/internal/egress"
	"github.com/codefly-dev/service-object-storage/internal/sessions"
)

// GatewayPort is the gateway image's listener port. The runtime maps the
// assigned host port and the deployment maps its service port to this one.
const GatewayPort = 9464

// Config is the fully resolved server configuration.
type Config struct {
	ListenAddr string
	// AuthToken is the shared secret every caller must present as the
	// callertoken.MetadataKey metadata header, whitespace-trimmed: a secret delivered
	// through a YAML block scalar or an env file arrives with a trailing
	// newline, and enforcing that byte would reject every client that sends the
	// secret the operator thinks they configured. Empty means the listener is
	// unauthenticated, which FromEnv only resolves when the operator has
	// explicitly accepted it.
	AuthToken string
	Backend   backend.Config
	Health    HealthConfig
	// Composed is SOS_COMPOSED_ENDPOINTS: the endpoints of the service's
	// composed dependencies, which a binding may name although they are not
	// public. The agent's Runtime writes it from the dependency network mappings
	// codefly resolved; it is not an operator setting. See egress.Composed.
	Composed egress.Composed
	// Scoped is the scoped-session configuration; its zero Mode is "off".
	Scoped ScopedConfig
}

// ScopedConfig is SOS_SCOPED_*: whether calls run under sessions confined to
// one scope, and their bounds. Off is the default, and with it a gateway
// behaves exactly as it did before scoped sessions existed.
type ScopedConfig struct {
	// Mode is SOS_SCOPED_SESSIONS: "off", "allow" or "require".
	Mode string
	// Grants is SOS_SCOPED_GRANTS: what the authenticated caller may ask
	// sessions for.
	Grants sessions.Grants
	// TTL is SOS_SCOPED_SESSION_TTL, the lifetime asked of the issuer.
	TTL time.Duration
	// CacheSize is SOS_SCOPED_SESSION_CACHE, the most sessions held.
	CacheSize int
	// Presign is SOS_SCOPED_PRESIGN: whether a URL may be signed by a
	// scope's session. PresignMax is SOS_SCOPED_PRESIGN_MAX_EXPIRY.
	Presign    bool
	PresignMax time.Duration
}

// HealthConfig paces the background probe that drives the gRPC health service.
// Interval bounds how stale a reported access check can be — a probe that
// succeeded once is never replayed beyond it.
type HealthConfig struct {
	Interval time.Duration
	Timeout  time.Duration
}

// FromEnv resolves configuration from SOS_* environment variables.
func FromEnv() (Config, error) {
	cfg := Config{
		ListenAddr: env("SOS_LISTEN", ":"+strconv.Itoa(GatewayPort)),
		AuthToken:  strings.TrimSpace(os.Getenv("SOS_AUTH_TOKEN")),
		Backend: backend.Config{
			Kind:               env("SOS_BACKEND", "minio"),
			Bucket:             os.Getenv("SOS_BUCKET"),
			Prefix:             os.Getenv("SOS_PREFIX"),
			Region:             env("SOS_REGION", "us-east-1"),
			Endpoint:           os.Getenv("SOS_ENDPOINT"),
			UsePathStyle:       envBool("SOS_USE_PATH_STYLE", false),
			AccessKey:          os.Getenv("SOS_ACCESS_KEY"),
			SecretKey:          os.Getenv("SOS_SECRET_KEY"),
			GCSCredentialsFile: os.Getenv("SOS_GCS_CREDENTIALS_FILE"),
			AzureAccount:       os.Getenv("SOS_AZURE_ACCOUNT"),
			AzureKey:           os.Getenv("SOS_AZURE_KEY"),
			PresignMaxExpiry:   envDuration("SOS_PRESIGN_MAX_EXPIRY", 0),
			ProbeStrategy:      backend.ProbeStrategy(env("SOS_PROBE_STRATEGY", string(backend.ProbeList))),
			ProbeKey:           os.Getenv("SOS_PROBE_KEY"),
		},
		Health: HealthConfig{
			Interval: envDuration("SOS_PROBE_INTERVAL", 10*time.Second),
			Timeout:  envDuration("SOS_PROBE_TIMEOUT", 5*time.Second),
		},
	}
	if cfg.Backend.Bucket == "" {
		return Config{}, fmt.Errorf("SOS_BUCKET is required")
	}
	composed, err := egress.ParseComposed(os.Getenv("SOS_COMPOSED_ENDPOINTS"))
	if err != nil {
		return Config{}, fmt.Errorf("SOS_COMPOSED_ENDPOINTS: %w", err)
	}
	cfg.Composed = composed
	if err := callertoken.CheckListener(cfg.AuthToken, envBool("SOS_ALLOW_ANONYMOUS", false), callertoken.Listener{
		TokenVar: "SOS_AUTH_TOKEN", AnonymousVar: "SOS_ALLOW_ANONYMOUS",
		Exposure: "has bucket-wide read/write/delete/presign",
	}); err != nil {
		return Config{}, err
	}
	switch cfg.Backend.ProbeStrategy {
	case backend.ProbeList:
	case backend.ProbeStat:
		if cfg.Backend.ProbeKey == "" {
			return Config{}, fmt.Errorf("SOS_PROBE_KEY is required when SOS_PROBE_STRATEGY=%s", backend.ProbeStat)
		}
	default:
		return Config{}, fmt.Errorf("unknown SOS_PROBE_STRATEGY %q (want %q or %q)",
			cfg.Backend.ProbeStrategy, backend.ProbeList, backend.ProbeStat)
	}
	// A non-positive interval panics time.NewTicker inside the readiness
	// monitor's goroutine, taking the process down with no way to recover; a
	// non-positive timeout expires every probe context before it is used, so
	// readiness is permanently NOT_SERVING with no cause an operator can see.
	// Both are silent at parse time (envDuration only falls back on empty or
	// unparseable input, so "0s" and "-1s" arrive intact), so they are rejected
	// here where the message can name the variable.
	if cfg.Health.Interval <= 0 {
		return Config{}, fmt.Errorf("SOS_PROBE_INTERVAL must be positive, got %s", cfg.Health.Interval)
	}
	if cfg.Health.Timeout <= 0 {
		return Config{}, fmt.Errorf("SOS_PROBE_TIMEOUT must be positive, got %s", cfg.Health.Timeout)
	}
	if err := checkBackendIsComplete(cfg.Backend); err != nil {
		return Config{}, err
	}
	prefix, err := backend.NormalizePrefix(cfg.Backend.Prefix)
	if err != nil {
		return Config{}, err
	}
	cfg.Backend.Prefix = prefix
	if cfg.Scoped, err = scopedFromEnv(cfg.Backend); err != nil {
		return Config{}, err
	}
	// MinIO addresses buckets path-style by default.
	if cfg.Backend.Kind == "minio" && os.Getenv("SOS_USE_PATH_STYLE") == "" {
		cfg.Backend.UsePathStyle = true
	}
	return cfg, nil
}

// checkBackendIsComplete refuses a backend selection that cannot open a store,
// naming the variable that is missing. Without it the failure surfaces from
// inside the backend's SDK — MinIO with no endpoint reports "Endpoint:  does
// not follow ip address or domain name standards", which names neither the
// variable nor the fact that nothing was configured.
func checkBackendIsComplete(b backend.Config) error {
	switch b.Kind {
	case "minio":
		if strings.TrimSpace(b.Endpoint) == "" {
			return fmt.Errorf("SOS_BACKEND=minio requires SOS_ENDPOINT (the host:port of a MinIO server), and none is set. " +
				"minio is the default backend when SOS_BACKEND is unset, so a gateway deployed without a MinIO to talk to lands here: " +
				"select the store the environment actually provides instead, e.g. SOS_BACKEND=gcs with SOS_BUCKET (and optionally SOS_PREFIX)")
		}
	case "azure":
		if strings.TrimSpace(b.AzureAccount) == "" && strings.TrimSpace(b.Endpoint) == "" {
			return fmt.Errorf("SOS_BACKEND=azure requires SOS_AZURE_ACCOUNT (the storage account name) or SOS_ENDPOINT, and neither is set")
		}
	}
	return nil
}

func env(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func envBool(key string, def bool) bool {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		return def
	}
	return b
}

func envDuration(key string, def time.Duration) time.Duration {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		return def
	}
	return d
}

// defaultScopedPresignMax is how long a URL signed by a scope's session may
// live when SOS_SCOPED_PRESIGN_MAX_EXPIRY is unset.
const defaultScopedPresignMax = 5 * time.Minute

// scopedFromEnv resolves SOS_SCOPED_*. Everything that would leave a gateway
// claiming scoped sessions it cannot honour is refused here, at start: a
// store whose issuer is not qualified above all, because the only way to
// serve a scoped call on it would be the bucket-wide credential.
func scopedFromEnv(store backend.Config) (ScopedConfig, error) {
	scoped := ScopedConfig{Mode: env("SOS_SCOPED_SESSIONS", "off")}
	switch scoped.Mode {
	case "off":
		return scoped, nil
	case "allow", "require":
	default:
		return ScopedConfig{}, fmt.Errorf("unknown SOS_SCOPED_SESSIONS %q (want off, allow or require)", scoped.Mode)
	}
	issuer, err := sessions.IssuerFor(store)
	if err != nil {
		return ScopedConfig{}, fmt.Errorf("SOS_SCOPED_SESSIONS=%s: %w", scoped.Mode, err)
	}
	if issuer.Qualification() != sessions.Qualified {
		return ScopedConfig{}, fmt.Errorf("SOS_SCOPED_SESSIONS=%s cannot be served on SOS_BACKEND=%s: its session issuer is %s, "+
			"and the gateway does not fall back to its bucket-wide credential. Leave SOS_SCOPED_SESSIONS off on this backend until its issuer is qualified",
			scoped.Mode, store.Kind, issuer.Qualification())
	}
	if scoped.Grants, err = sessions.ParseGrants(os.Getenv("SOS_SCOPED_GRANTS")); err != nil {
		return ScopedConfig{}, fmt.Errorf("SOS_SCOPED_GRANTS: %w", err)
	}
	if len(scoped.Grants) == 0 {
		return ScopedConfig{}, fmt.Errorf("SOS_SCOPED_SESSIONS=%s requires SOS_SCOPED_GRANTS: with no grant every scoped call is refused", scoped.Mode)
	}
	if scoped.TTL, err = strictDuration("SOS_SCOPED_SESSION_TTL", sessions.DefaultTTL); err != nil {
		return ScopedConfig{}, err
	}
	if scoped.TTL < sessions.MinTTL || scoped.TTL > sessions.MaxTTL {
		return ScopedConfig{}, fmt.Errorf("SOS_SCOPED_SESSION_TTL must be between %s and %s, got %s", sessions.MinTTL, sessions.MaxTTL, scoped.TTL)
	}
	scoped.CacheSize = sessions.DefaultCacheSize
	if raw := os.Getenv("SOS_SCOPED_SESSION_CACHE"); raw != "" {
		if scoped.CacheSize, err = strconv.Atoi(raw); err != nil || scoped.CacheSize < 1 || scoped.CacheSize > sessions.MaxCacheSize {
			return ScopedConfig{}, fmt.Errorf("SOS_SCOPED_SESSION_CACHE must be between 1 and %d, got %q", sessions.MaxCacheSize, raw)
		}
	}
	if raw := os.Getenv("SOS_SCOPED_PRESIGN"); raw != "" {
		if scoped.Presign, err = strconv.ParseBool(raw); err != nil {
			return ScopedConfig{}, fmt.Errorf("SOS_SCOPED_PRESIGN must be true or false, got %q", raw)
		}
	}
	if scoped.PresignMax, err = strictDuration("SOS_SCOPED_PRESIGN_MAX_EXPIRY", defaultScopedPresignMax); err != nil {
		return ScopedConfig{}, err
	}
	if scoped.PresignMax < time.Second || scoped.PresignMax > scoped.TTL {
		return ScopedConfig{}, fmt.Errorf("SOS_SCOPED_PRESIGN_MAX_EXPIRY must be between 1s and the session lifetime %s, got %s", scoped.TTL, scoped.PresignMax)
	}
	return scoped, nil
}

// strictDuration reads a duration and refuses one it cannot parse: a bound
// that silently became its default is not the bound the operator set.
func strictDuration(key string, def time.Duration) (time.Duration, error) {
	raw := os.Getenv(key)
	if raw == "" {
		return def, nil
	}
	parsed, err := time.ParseDuration(raw)
	if err != nil {
		return 0, fmt.Errorf("%s: %w", key, err)
	}
	return parsed, nil
}
