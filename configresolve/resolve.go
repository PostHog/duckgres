// Package configresolve owns the precedence-aware merge of duckgres
// configuration sources (CLI flags > env > YAML > built-in defaults). It
// produces a Resolved value that the all-in-one duckgres binary, and
// eventually cmd/duckgres-controlplane and cmd/duckgres-worker, all feed
// directly into server / controlplane / duckdbservice startup. The package
// is intentionally separate from configloader (which only owns YAML
// parsing) so configloader can stay light; configresolve is heavy by
// design and pulls in server, controlplane, and server/ducklake.
package configresolve

import (
	"strconv"
	"strings"
	"time"

	"github.com/posthog/duckgres/configloader"
	"github.com/posthog/duckgres/controlplane"
	"github.com/posthog/duckgres/server"
	"github.com/posthog/duckgres/server/ducklake"
)

// CLIInputs carries the post-flag.Parse() values from the binary's main
// plus a Set map indicating which flags the user actually provided. The
// caller is the source of truth for "was this flag set", since flag.Visit
// only sees flags that landed in os.Args; defaults look identical to
// unset flags from the resolver's perspective without this signal.
type CLIInputs struct {
	Set map[string]bool

	Host                        string
	Port                        int
	DataDir                     string
	CertFile                    string
	KeyFile                     string
	FilePersistence             bool
	ProcessIsolation            bool
	IdleTimeout                 string
	SessionInitTimeout          string
	StatementTimeout            string
	ProtocolMemoryBudget        string
	MaxWireMessageSize          string
	MemoryLimit                 string
	Threads                     int
	MemoryBudget                string
	MemoryRebalance             bool
	DuckLakeDeltaCatalogEnabled bool
	DuckLakeDeltaCatalogPath    string
	DuckLakeDefaultSpecVersion  string
	ProcessMinWorkers           int
	ProcessMaxWorkers           int
	ProcessRetireOnSessionEnd   bool
	WorkerQueueTimeout          string
	WorkerIdleTimeout           string
	HandoverDrainTimeout        string
	ACMEDomain                  string
	ACMEEmail                   string
	ACMECacheDir                string
	ACMEDNSProvider             string
	ACMEDNSZoneID               string
	MaxConnections              int
	ConfigStoreConn             string
	ConfigPollInterval          string
	InternalSecret              string
	InternalSecretFallbacks     string
	ReadOnlySecret              string
	ReadOnlySecretFallbacks     string
	SNIRoutingMode              string
	ManagedHostnameSuffixes     string
	WorkerBackend               string
	K8sWorkerImage              string
	K8sWorkerNamespace          string
	K8sControlPlaneID           string
	K8sWorkerPort               int
	K8sWorkerSecret             string
	K8sWorkerConfigMap          string
	K8sWorkerImagePullPolicy    string
	K8sWorkerServiceAccount     string
	K8sWorkerCPURequest         string
	K8sWorkerMemoryRequest      string
	K8sWorkerNodeSelector       string
	K8sWorkerTolerationKey      string
	K8sWorkerTolerationValue    string
	AWSRegion                   string
	QueryLog                    bool

	AdmissionReclaimerMaxReservations int
}

type Resolved struct {
	Server                          server.Config
	ProcessMinWorkers               int
	ProcessMaxWorkers               int
	ProcessRetireOnSessionEnd       bool
	SessionInitTimeout              time.Duration
	StatementTimeout                time.Duration
	WorkerQueueTimeout              time.Duration
	WorkerIdleTimeout               time.Duration
	HandoverDrainTimeout            time.Duration
	WorkerBackend                   string
	K8sWorkerImage                  string
	K8sWorkerNamespace              string
	K8sControlPlaneID               string
	K8sWorkerPort                   int
	K8sWorkerSecret                 string
	K8sWorkerConfigMap              string
	K8sWorkerImagePullPolicy        string
	K8sWorkerServiceAccount         string
	K8sWorkerCPURequest             string
	K8sWorkerMemoryRequest          string
	K8sWorkerNodeSelector           string
	K8sWorkerTolerationKey          string
	K8sWorkerTolerationValue        string
	K8sAllowClientWorkerProfile     bool
	K8sWorkerPriorityClassName      string
	K8sPlaceholderImage             string
	K8sPlaceholderPriorityClassName string
	K8sWorkerProfileMinCPU          string
	K8sWorkerProfileMaxCPU          string
	K8sWorkerProfileMinMemory       string
	K8sWorkerProfileMaxMemory       string
	K8sWorkerMaxTTL                 time.Duration
	K8sWorkerDefaultTTL             time.Duration
	K8sExploratoryTierEnabled       bool
	K8sExploratoryWorkerCPU         string
	K8sExploratoryWorkerMemory      string
	K8sExploratoryWorkerTTL         time.Duration
	K8sReshardPodCPU                string
	K8sReshardPodMemory             string
	AWSRegion                       string
	ConfigStoreConn                 string
	ConfigPollInterval              time.Duration
	InternalSecret                  string
	InternalSecretFallbacks         []string
	ReadOnlySecret                  string
	ReadOnlySecretFallbacks         []string
	UserSecretKey                   string
	SNIRoutingMode                  string
	ManagedHostnameSuffixes         []string
	MetadataHostnameSuffixes        []string
	MetadataProxyMaxConns           int
	DucklingBucketSuffix            string
	DuckLakeDefaultSpecVersion      string

	AdmissionReclaimerMaxReservations int
}

func intPtr(n int) *int    { return &n }
func boolPtr(b bool) *bool { return &b }

func DefaultServerConfig() server.Config {
	return server.Config{
		Host:               "0.0.0.0",
		Port:               5432,
		DataDir:            "./data",
		SessionInitTimeout: server.DefaultSessionInitTimeout,
		TLSCertFile:        "./certs/server.crt",
		TLSKeyFile:         "./certs/server.key",
		Users: map[string]string{
			"postgres": "postgres",
		},
		Extensions: []string{"ducklake"},
		DuckLake: server.DuckLakeConfig{
			CheckpointInterval:              24 * time.Hour,
			DataInliningRowLimit:            intPtr(0),
			DisableMetadataThreadLocalCache: boolPtr(true),
			DeltaCatalogEnabled:             true,
		},
		QueryLog: server.QueryLogConfig{
			Enabled:       true,
			FlushInterval: 5 * time.Second,
			BatchSize:     1000,
			StartEvents:   server.QueryStartEventsData,
			Metadata:      true,
		},
	}
}

// ResolveEffective layers CLI inputs on top of env vars on top of YAML on
// top of built-in defaults to produce the runtime config every duckgres
// binary boots from. getenv and warn are pluggable so unit tests can run
// without touching os.Getenv or stderr; nil maps to no-op equivalents.
func ResolveEffective(fileCfg *configloader.FileConfig, cli CLIInputs, getenv func(string) string, warn func(string)) Resolved {
	if getenv == nil {
		getenv = func(string) string { return "" }
	}
	if warn == nil {
		warn = func(string) {}
	}
	if cli.Set == nil {
		cli.Set = map[string]bool{}
	}

	cfg := DefaultServerConfig()
	defaultQueryLog := cfg.QueryLog
	workerQueueTimeout := 60 * time.Second
	admissionReclaimerMaxReservations := controlplane.DefaultAdmissionReclaimerMaxReservations
	var workerIdleTimeout time.Duration
	var handoverDrainTimeout time.Duration
	var processMinWorkers, processMaxWorkers int
	var processRetireOnSessionEnd bool
	var workerBackend string
	// Connection-string worker-sizing config (all default to off/empty).
	var k8sAllowClientWorkerProfile bool
	var k8sWorkerProfileMinCPU, k8sWorkerProfileMaxCPU, k8sWorkerProfileMinMemory, k8sWorkerProfileMaxMemory string
	var k8sWorkerMaxTTL, k8sWorkerDefaultTTL time.Duration
	var k8sWorkerPriorityClassName string
	var k8sPlaceholderImage, k8sPlaceholderPriorityClassName string
	var k8sWorkerImage, k8sWorkerNamespace, k8sControlPlaneID string
	var k8sWorkerPort int
	var k8sWorkerSecret, k8sWorkerConfigMap, k8sWorkerImagePullPolicy string
	k8sWorkerServiceAccount := controlplane.DefaultK8sWorkerServiceAccount
	var k8sWorkerCPURequest, k8sWorkerMemoryRequest string
	var k8sWorkerNodeSelector, k8sWorkerTolerationKey, k8sWorkerTolerationValue string
	var k8sReshardPodCPU, k8sReshardPodMemory string
	var k8sExploratoryTierEnabled bool
	var k8sExploratoryWorkerCPU, k8sExploratoryWorkerMemory string
	var k8sExploratoryWorkerTTL time.Duration
	var awsRegion string
	var configStoreConn string
	var configPollInterval time.Duration
	var internalSecret string
	var internalSecretFallbacks []string
	var readOnlySecret string
	var readOnlySecretFallbacks []string
	var userSecretKey string
	var sniRoutingMode string
	var managedHostnameSuffixes []string
	var metadataHostnameSuffixes []string
	metadataProxyMaxConnections := 20
	var ducklingBucketSuffix string

	if fileCfg != nil {
		if fileCfg.Host != "" {
			cfg.Host = fileCfg.Host
		}
		if fileCfg.Port != 0 {
			cfg.Port = fileCfg.Port
		}
		if fileCfg.DataDir != "" {
			cfg.DataDir = fileCfg.DataDir
		}
		if fileCfg.TLS.Cert != "" {
			cfg.TLSCertFile = fileCfg.TLS.Cert
		}
		if fileCfg.TLS.Key != "" {
			cfg.TLSKeyFile = fileCfg.TLS.Key
		}
		if len(fileCfg.Users) > 0 {
			cfg.Users = fileCfg.Users
		}

		if fileCfg.RateLimit.MaxFailedAttempts > 0 {
			cfg.RateLimit.MaxFailedAttempts = fileCfg.RateLimit.MaxFailedAttempts
		}
		if fileCfg.RateLimit.MaxConnectionsPerIP > 0 {
			cfg.RateLimit.MaxConnectionsPerIP = fileCfg.RateLimit.MaxConnectionsPerIP
		}
		if fileCfg.RateLimit.MaxConnections > 0 {
			cfg.RateLimit.MaxConnections = fileCfg.RateLimit.MaxConnections
		}
		if fileCfg.RateLimit.FailedAttemptWindow != "" {
			if d, err := time.ParseDuration(fileCfg.RateLimit.FailedAttemptWindow); err == nil {
				cfg.RateLimit.FailedAttemptWindow = d
			} else {
				warn("Invalid failed_attempt_window duration: " + err.Error())
			}
		}
		if fileCfg.RateLimit.BanDuration != "" {
			if d, err := time.ParseDuration(fileCfg.RateLimit.BanDuration); err == nil {
				cfg.RateLimit.BanDuration = d
			} else {
				warn("Invalid ban_duration duration: " + err.Error())
			}
		}

		if len(fileCfg.Extensions) > 0 {
			cfg.Extensions = fileCfg.Extensions
		}

		if fileCfg.DuckLake.MetadataStore != "" {
			cfg.DuckLake.MetadataStore = fileCfg.DuckLake.MetadataStore
		}
		if fileCfg.DuckLake.ObjectStore != "" {
			cfg.DuckLake.ObjectStore = fileCfg.DuckLake.ObjectStore
		}
		if fileCfg.DuckLake.DataPath != "" {
			cfg.DuckLake.DataPath = fileCfg.DuckLake.DataPath
		}
		if fileCfg.DuckLake.DeltaCatalogEnabled != nil {
			cfg.DuckLake.DeltaCatalogEnabled = *fileCfg.DuckLake.DeltaCatalogEnabled
		}
		if fileCfg.DuckLake.DeltaCatalogPath != "" {
			cfg.DuckLake.DeltaCatalogPath = fileCfg.DuckLake.DeltaCatalogPath
		}
		if fileCfg.DuckLake.DisableMetadataThreadLocalCache != nil {
			cfg.DuckLake.DisableMetadataThreadLocalCache = boolPtr(*fileCfg.DuckLake.DisableMetadataThreadLocalCache)
		}
		if fileCfg.DuckLake.S3Provider != "" {
			cfg.DuckLake.S3Provider = fileCfg.DuckLake.S3Provider
		}
		if fileCfg.DuckLake.S3Endpoint != "" {
			cfg.DuckLake.S3Endpoint = fileCfg.DuckLake.S3Endpoint
		}
		if fileCfg.DuckLake.S3AccessKey != "" {
			cfg.DuckLake.S3AccessKey = fileCfg.DuckLake.S3AccessKey
		}
		if fileCfg.DuckLake.S3SecretKey != "" {
			cfg.DuckLake.S3SecretKey = fileCfg.DuckLake.S3SecretKey
		}
		if fileCfg.DuckLake.S3Region != "" {
			cfg.DuckLake.S3Region = fileCfg.DuckLake.S3Region
		}
		cfg.DuckLake.S3UseSSL = fileCfg.DuckLake.S3UseSSL
		if fileCfg.DuckLake.S3URLStyle != "" {
			cfg.DuckLake.S3URLStyle = fileCfg.DuckLake.S3URLStyle
		}
		if fileCfg.DuckLake.S3Chain != "" {
			cfg.DuckLake.S3Chain = fileCfg.DuckLake.S3Chain
		}
		if fileCfg.DuckLake.S3Profile != "" {
			cfg.DuckLake.S3Profile = fileCfg.DuckLake.S3Profile
		}
		if fileCfg.DuckLake.CheckpointInterval != "" {
			if d, err := time.ParseDuration(fileCfg.DuckLake.CheckpointInterval); err == nil {
				cfg.DuckLake.CheckpointInterval = d
			} else {
				warn("Invalid ducklake.checkpoint_interval duration: " + err.Error())
			}
		}
		if fileCfg.DuckLake.DataInliningRowLimit != nil {
			if *fileCfg.DuckLake.DataInliningRowLimit < 0 {
				warn("ducklake.data_inlining_row_limit must be >= 0")
			} else {
				cfg.DuckLake.DataInliningRowLimit = fileCfg.DuckLake.DataInliningRowLimit
			}
		}

		cfg.FilePersistence = fileCfg.FilePersistence
		cfg.ProcessIsolation = fileCfg.ProcessIsolation
		if fileCfg.IdleTimeout != "" {
			if d, err := time.ParseDuration(fileCfg.IdleTimeout); err == nil {
				cfg.IdleTimeout = d
			} else {
				warn("Invalid idle_timeout duration: " + err.Error())
			}
		}
		if fileCfg.StatementTimeout != "" {
			if d, err := time.ParseDuration(fileCfg.StatementTimeout); err == nil {
				cfg.StatementTimeout = d
			} else {
				warn("Invalid statement_timeout duration: " + err.Error())
			}
		}
		if fileCfg.ProtocolMemoryBudget != "" {
			if n, err := parseByteSize(fileCfg.ProtocolMemoryBudget); err == nil {
				cfg.ProtocolMemoryBudget = n
			} else {
				warn("Invalid protocol_memory_budget: " + err.Error())
			}
		}
		if fileCfg.MaxWireMessageSize != "" {
			if n, err := parseByteSize(fileCfg.MaxWireMessageSize); err == nil {
				cfg.MaxWireMessageSize = n
			} else {
				warn("Invalid max_wire_message_size: " + err.Error())
			}
		}
		if fileCfg.SessionInitTimeout != "" {
			if d, err := time.ParseDuration(fileCfg.SessionInitTimeout); err == nil {
				cfg.SessionInitTimeout = d
			} else {
				warn("Invalid session_init_timeout duration: " + err.Error())
			}
		}
		if fileCfg.MemoryLimit != "" {
			cfg.MemoryLimit = fileCfg.MemoryLimit
		}
		if fileCfg.Threads != 0 {
			cfg.Threads = fileCfg.Threads
		}
		if fileCfg.MemoryBudget != "" {
			cfg.MemoryBudget = fileCfg.MemoryBudget
		}
		if fileCfg.MemoryRebalance != nil {
			cfg.MemoryRebalance = *fileCfg.MemoryRebalance
		}
		if fileCfg.Process.MinWorkers != 0 {
			processMinWorkers = fileCfg.Process.MinWorkers
		}
		if fileCfg.Process.MaxWorkers != 0 {
			processMaxWorkers = fileCfg.Process.MaxWorkers
		}
		if fileCfg.Process.RetireOnSessionEnd != nil {
			processRetireOnSessionEnd = *fileCfg.Process.RetireOnSessionEnd
		}
		if fileCfg.WorkerQueueTimeout != "" {
			if d, err := time.ParseDuration(fileCfg.WorkerQueueTimeout); err == nil {
				workerQueueTimeout = d
			} else {
				warn("Invalid worker_queue_timeout duration: " + err.Error())
			}
		}
		if fileCfg.AdmissionReclaimerMaxReservations > 0 {
			admissionReclaimerMaxReservations = fileCfg.AdmissionReclaimerMaxReservations
		} else if fileCfg.AdmissionReclaimerMaxReservations < 0 {
			warn("admission_reclaimer_max_reservations must be > 0")
		}
		if fileCfg.WorkerIdleTimeout != "" {
			if d, err := time.ParseDuration(fileCfg.WorkerIdleTimeout); err == nil {
				workerIdleTimeout = d
			} else {
				warn("Invalid worker_idle_timeout duration: " + err.Error())
			}
		}
		if fileCfg.HandoverDrainTimeout != "" {
			if d, err := time.ParseDuration(fileCfg.HandoverDrainTimeout); err == nil {
				handoverDrainTimeout = d
			} else {
				warn("Invalid handover_drain_timeout duration: " + err.Error())
			}
		}
		if len(fileCfg.PassthroughUsers) > 0 {
			cfg.PassthroughUsers = make(map[string]bool, len(fileCfg.PassthroughUsers))
			for _, u := range fileCfg.PassthroughUsers {
				cfg.PassthroughUsers[u] = true
			}
		}

		// Query log configuration
		if fileCfg.QueryLog.Enabled != nil {
			cfg.QueryLog.Enabled = *fileCfg.QueryLog.Enabled
		}
		if fileCfg.QueryLog.FlushInterval != "" {
			if d, err := time.ParseDuration(fileCfg.QueryLog.FlushInterval); err == nil {
				cfg.QueryLog.FlushInterval = d
			} else {
				warn("Invalid query_log.flush_interval duration: " + err.Error())
			}
		}
		if fileCfg.QueryLog.Metadata != nil {
			cfg.QueryLog.Metadata = *fileCfg.QueryLog.Metadata
		}
		if fileCfg.QueryLog.StartEvents != "" {
			cfg.QueryLog.StartEvents = server.NormalizeQueryStartEvents(fileCfg.QueryLog.StartEvents)
		}
		if fileCfg.QueryLog.BatchSize > 0 {
			cfg.QueryLog.BatchSize = fileCfg.QueryLog.BatchSize
		}

		if fileCfg.TLS.ACME.Domain != "" {
			cfg.ACMEDomain = fileCfg.TLS.ACME.Domain
		}
		if fileCfg.TLS.ACME.Email != "" {
			cfg.ACMEEmail = fileCfg.TLS.ACME.Email
		}
		if fileCfg.TLS.ACME.CacheDir != "" {
			cfg.ACMECacheDir = fileCfg.TLS.ACME.CacheDir
		}
		if fileCfg.TLS.ACME.DNSProvider != "" {
			cfg.ACMEDNSProvider = fileCfg.TLS.ACME.DNSProvider
		}
		if fileCfg.TLS.ACME.DNSZoneID != "" {
			cfg.ACMEDNSZoneID = fileCfg.TLS.ACME.DNSZoneID
		}

		if fileCfg.WorkerBackend != "" {
			workerBackend = fileCfg.WorkerBackend
		}
		if fileCfg.K8s.WorkerImage != "" {
			k8sWorkerImage = fileCfg.K8s.WorkerImage
		}
		if fileCfg.K8s.WorkerNamespace != "" {
			k8sWorkerNamespace = fileCfg.K8s.WorkerNamespace
		}
		if fileCfg.K8s.ControlPlaneID != "" {
			k8sControlPlaneID = fileCfg.K8s.ControlPlaneID
		}
		if fileCfg.K8s.WorkerPort != 0 {
			k8sWorkerPort = fileCfg.K8s.WorkerPort
		}
		if fileCfg.K8s.WorkerSecret != "" {
			k8sWorkerSecret = fileCfg.K8s.WorkerSecret
		}
		if fileCfg.K8s.WorkerConfigMap != "" {
			k8sWorkerConfigMap = fileCfg.K8s.WorkerConfigMap
		}
		if fileCfg.K8s.WorkerImagePullPolicy != "" {
			k8sWorkerImagePullPolicy = fileCfg.K8s.WorkerImagePullPolicy
		}
		if fileCfg.K8s.WorkerServiceAccount != "" {
			k8sWorkerServiceAccount = fileCfg.K8s.WorkerServiceAccount
		}
		if fileCfg.DuckLake.DefaultSpecVersion != "" {
			cfg.DuckLake.SpecVersion = fileCfg.DuckLake.DefaultSpecVersion
		}
	}

	if v := getenv("DUCKGRES_HOST"); v != "" {
		cfg.Host = v
	}
	if v := getenv("DUCKGRES_PORT"); v != "" {
		if p, err := strconv.Atoi(v); err == nil {
			cfg.Port = p
		}
	}
	if v := getenv("DUCKGRES_DATA_DIR"); v != "" {
		cfg.DataDir = v
	}
	if v := getenv("DUCKGRES_CERT"); v != "" {
		cfg.TLSCertFile = v
	}
	if v := getenv("DUCKGRES_KEY"); v != "" {
		cfg.TLSKeyFile = v
	}
	if v := getenv("DUCKGRES_DUCKLAKE_METADATA_STORE"); v != "" {
		cfg.DuckLake.MetadataStore = v
	}
	if v := getenv("DUCKGRES_DUCKLAKE_OBJECT_STORE"); v != "" {
		cfg.DuckLake.ObjectStore = v
	}
	if v := getenv("DUCKGRES_DUCKLAKE_DELTA_CATALOG_ENABLED"); v != "" {
		if b, err := strconv.ParseBool(v); err == nil {
			cfg.DuckLake.DeltaCatalogEnabled = b
		} else {
			warn("Invalid DUCKGRES_DUCKLAKE_DELTA_CATALOG_ENABLED: " + err.Error())
		}
	}
	if v := getenv("DUCKGRES_DUCKLAKE_DELTA_CATALOG_PATH"); v != "" {
		cfg.DuckLake.DeltaCatalogPath = v
	}
	if v := getenv("DUCKGRES_DUCKLAKE_DISABLE_METADATA_THREAD_LOCAL_CACHE"); v != "" {
		if b, err := strconv.ParseBool(v); err == nil {
			cfg.DuckLake.DisableMetadataThreadLocalCache = boolPtr(b)
		} else {
			warn("Invalid DUCKGRES_DUCKLAKE_DISABLE_METADATA_THREAD_LOCAL_CACHE: " + err.Error())
		}
	}
	if v := getenv("DUCKGRES_DUCKLAKE_S3_PROVIDER"); v != "" {
		cfg.DuckLake.S3Provider = v
	}
	if v := getenv("DUCKGRES_DUCKLAKE_S3_ENDPOINT"); v != "" {
		cfg.DuckLake.S3Endpoint = v
	}
	if v := getenv("DUCKGRES_DUCKLAKE_S3_ACCESS_KEY"); v != "" {
		cfg.DuckLake.S3AccessKey = v
	}
	if v := getenv("DUCKGRES_DUCKLAKE_S3_SECRET_KEY"); v != "" {
		cfg.DuckLake.S3SecretKey = v
	}
	if v := getenv("DUCKGRES_DUCKLAKE_S3_REGION"); v != "" {
		cfg.DuckLake.S3Region = v
	}
	if v := getenv("DUCKGRES_DUCKLAKE_S3_USE_SSL"); v != "" {
		if b, err := strconv.ParseBool(v); err == nil {
			cfg.DuckLake.S3UseSSL = b
		} else {
			warn("Invalid DUCKGRES_DUCKLAKE_S3_USE_SSL: " + err.Error())
		}
	}
	if v := getenv("DUCKGRES_DUCKLAKE_S3_URL_STYLE"); v != "" {
		cfg.DuckLake.S3URLStyle = v
	}
	if v := getenv("DUCKGRES_DUCKLAKE_S3_CHAIN"); v != "" {
		cfg.DuckLake.S3Chain = v
	}
	if v := getenv("DUCKGRES_DUCKLAKE_S3_PROFILE"); v != "" {
		cfg.DuckLake.S3Profile = v
	}
	if v := getenv("DUCKGRES_FILE_PERSISTENCE"); v != "" {
		if b, err := strconv.ParseBool(v); err == nil {
			cfg.FilePersistence = b
		} else {
			warn("Invalid DUCKGRES_FILE_PERSISTENCE: " + err.Error())
		}
	}
	if v := getenv("DUCKGRES_DUCKLAKE_MIGRATE"); v != "" {
		if b, err := strconv.ParseBool(v); err == nil {
			cfg.DuckLake.Migrate = b
		}
	}
	if v := getenv("DUCKGRES_DUCKLAKE_CHECKPOINT_INTERVAL"); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			cfg.DuckLake.CheckpointInterval = d
		} else {
			warn("Invalid DUCKGRES_DUCKLAKE_CHECKPOINT_INTERVAL duration: " + err.Error())
		}
	}
	if v := getenv("DUCKGRES_DUCKLAKE_DATA_INLINING_ROW_LIMIT"); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			if n < 0 {
				warn("DUCKGRES_DUCKLAKE_DATA_INLINING_ROW_LIMIT must be >= 0")
			} else {
				cfg.DuckLake.DataInliningRowLimit = &n
			}
		} else {
			warn("Invalid DUCKGRES_DUCKLAKE_DATA_INLINING_ROW_LIMIT: " + err.Error())
		}
	}
	if v := getenv("DUCKGRES_DUCKLAKE_DEFAULT_SPEC_VERSION"); v != "" {
		cfg.DuckLake.SpecVersion = v
	}
	if v := getenv("DUCKGRES_PROCESS_ISOLATION"); v != "" {
		if b, err := strconv.ParseBool(v); err == nil {
			cfg.ProcessIsolation = b
		} else {
			warn("Invalid DUCKGRES_PROCESS_ISOLATION: " + err.Error())
		}
	}
	if v := getenv("DUCKGRES_IDLE_TIMEOUT"); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			cfg.IdleTimeout = d
		} else {
			warn("Invalid DUCKGRES_IDLE_TIMEOUT duration: " + err.Error())
		}
	}
	if v := getenv("DUCKGRES_CLIENT_IDLE_TIMEOUT_MAX"); v != "" {
		if d, err := time.ParseDuration(v); err == nil && d > 0 {
			cfg.ClientIdleTimeoutMax = d
		} else {
			warn("Invalid DUCKGRES_CLIENT_IDLE_TIMEOUT_MAX: must be a positive duration")
		}
	}
	if v := getenv("DUCKGRES_STATEMENT_TIMEOUT"); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			cfg.StatementTimeout = d
		} else {
			warn("Invalid DUCKGRES_STATEMENT_TIMEOUT duration: " + err.Error())
		}
	}
	if v := getenv("DUCKGRES_PROTOCOL_MEMORY_BUDGET"); v != "" {
		if n, err := parseByteSize(v); err == nil {
			cfg.ProtocolMemoryBudget = n
		} else {
			warn("Invalid DUCKGRES_PROTOCOL_MEMORY_BUDGET: " + err.Error())
		}
	}
	if v := getenv("DUCKGRES_MAX_WIRE_MESSAGE_SIZE"); v != "" {
		if n, err := parseByteSize(v); err == nil {
			cfg.MaxWireMessageSize = n
		} else {
			warn("Invalid DUCKGRES_MAX_WIRE_MESSAGE_SIZE: " + err.Error())
		}
	}
	if v := getenv("DUCKGRES_SESSION_INIT_TIMEOUT"); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			cfg.SessionInitTimeout = d
		} else {
			warn("Invalid DUCKGRES_SESSION_INIT_TIMEOUT duration: " + err.Error())
		}
	}
	if v := getenv("DUCKGRES_MEMORY_LIMIT"); v != "" {
		cfg.MemoryLimit = v
	}
	if v := getenv("DUCKGRES_THREADS"); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			cfg.Threads = n
		} else {
			warn("Invalid DUCKGRES_THREADS: " + err.Error())
		}
	}
	if v := getenv("DUCKGRES_MEMORY_BUDGET"); v != "" {
		cfg.MemoryBudget = v
	}
	if v := getenv("DUCKGRES_MEMORY_REBALANCE"); v != "" {
		if b, err := strconv.ParseBool(v); err == nil {
			cfg.MemoryRebalance = b
		} else {
			warn("Invalid DUCKGRES_MEMORY_REBALANCE: " + err.Error())
		}
	}
	if v := getenv("DUCKGRES_DISABLE_PARQUET_PREFETCHING"); v != "" {
		if b, err := strconv.ParseBool(v); err == nil {
			cfg.DisableParquetPrefetching = b
		} else {
			warn("Invalid DUCKGRES_DISABLE_PARQUET_PREFETCHING: " + err.Error())
		}
	}
	if v := getenv("DUCKGRES_DISABLE_EXTENSION_LOCKDOWN"); v != "" {
		if b, err := strconv.ParseBool(v); err == nil {
			cfg.DisableExtensionLockdown = b
		} else {
			warn("Invalid DUCKGRES_DISABLE_EXTENSION_LOCKDOWN (extension lockdown stays on): " + err.Error())
		}
	}
	if v := getenv("DUCKGRES_PROCESS_MIN_WORKERS"); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			processMinWorkers = n
		} else {
			warn("Invalid DUCKGRES_PROCESS_MIN_WORKERS: " + err.Error())
		}
	}
	if v := getenv("DUCKGRES_PROCESS_MAX_WORKERS"); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			processMaxWorkers = n
		} else {
			warn("Invalid DUCKGRES_PROCESS_MAX_WORKERS: " + err.Error())
		}
	}
	if v := getenv("DUCKGRES_PROCESS_RETIRE_ON_SESSION_END"); v != "" {
		if b, err := strconv.ParseBool(v); err == nil {
			processRetireOnSessionEnd = b
		} else {
			warn("Invalid DUCKGRES_PROCESS_RETIRE_ON_SESSION_END: " + err.Error())
		}
	}
	if v := getenv("DUCKGRES_WORKER_QUEUE_TIMEOUT"); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			workerQueueTimeout = d
		} else {
			warn("Invalid DUCKGRES_WORKER_QUEUE_TIMEOUT duration: " + err.Error())
		}
	}
	if v := getenv("DUCKGRES_ADMISSION_RECLAIMER_MAX_RESERVATIONS"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			admissionReclaimerMaxReservations = n
		} else if err != nil {
			warn("Invalid DUCKGRES_ADMISSION_RECLAIMER_MAX_RESERVATIONS: " + err.Error())
		} else {
			warn("DUCKGRES_ADMISSION_RECLAIMER_MAX_RESERVATIONS must be > 0")
		}
	}
	if v := getenv("DUCKGRES_WORKER_IDLE_TIMEOUT"); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			workerIdleTimeout = d
		} else {
			warn("Invalid DUCKGRES_WORKER_IDLE_TIMEOUT duration: " + err.Error())
		}
	}
	if v := getenv("DUCKGRES_HANDOVER_DRAIN_TIMEOUT"); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			handoverDrainTimeout = d
		} else {
			warn("Invalid DUCKGRES_HANDOVER_DRAIN_TIMEOUT duration: " + err.Error())
		}
	}
	if v := getenv("DUCKGRES_ACME_DOMAIN"); v != "" {
		cfg.ACMEDomain = v
	}
	if v := getenv("DUCKGRES_ACME_EMAIL"); v != "" {
		cfg.ACMEEmail = v
	}
	if v := getenv("DUCKGRES_ACME_CACHE_DIR"); v != "" {
		cfg.ACMECacheDir = v
	}
	if v := getenv("DUCKGRES_ACME_DNS_PROVIDER"); v != "" {
		cfg.ACMEDNSProvider = v
	}
	if v := getenv("DUCKGRES_ACME_DNS_ZONE_ID"); v != "" {
		cfg.ACMEDNSZoneID = v
	}
	if v := getenv("DUCKGRES_MAX_CONNECTIONS"); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			cfg.RateLimit.MaxConnections = n
		} else {
			warn("Invalid DUCKGRES_MAX_CONNECTIONS: " + err.Error())
		}
	}
	if v := getenv("DUCKGRES_CONFIG_STORE"); v != "" {
		configStoreConn = v
	}
	if v := getenv("DUCKGRES_CONFIG_POLL_INTERVAL"); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			configPollInterval = d
		} else {
			warn("Invalid DUCKGRES_CONFIG_POLL_INTERVAL duration: " + err.Error())
		}
	}
	if v := getenv("DUCKGRES_INTERNAL_SECRET"); v != "" {
		internalSecret = v
	}
	if v := getenv("DUCKGRES_INTERNAL_SECRET_FALLBACKS"); v != "" {
		internalSecretFallbacks = splitAndTrim(v, ",")
	}
	if v := getenv("DUCKGRES_READ_ONLY_SECRET"); v != "" {
		readOnlySecret = v
	}
	if v := getenv("DUCKGRES_READ_ONLY_SECRET_FALLBACKS"); v != "" {
		readOnlySecretFallbacks = splitAndTrim(v, ",")
	}
	// Env-only (no CLI flag, no YAML): the AES key for user persistent
	// secrets should only arrive via a mounted K8s Secret.
	if v := getenv("DUCKGRES_USER_SECRET_KEY"); v != "" {
		userSecretKey = v
	}
	if v := getenv("DUCKGRES_SNI_ROUTING_MODE"); v != "" {
		sniRoutingMode = v
	}
	if v := getenv("DUCKGRES_MANAGED_HOSTNAME_SUFFIXES"); v != "" {
		managedHostnameSuffixes = splitAndTrim(v, ",")
	}
	if v := getenv("DUCKGRES_METADATA_HOSTNAME_SUFFIXES"); v != "" {
		metadataHostnameSuffixes = splitAndTrim(v, ",")
	}
	if v := getenv("DUCKGRES_METADATA_PROXY_MAX_CONNECTIONS_PER_ORG"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			metadataProxyMaxConnections = n
		} else if err != nil {
			warn("Invalid DUCKGRES_METADATA_PROXY_MAX_CONNECTIONS_PER_ORG: " + err.Error())
		} else {
			warn("DUCKGRES_METADATA_PROXY_MAX_CONNECTIONS_PER_ORG must be > 0")
		}
	}
	// Env-only (set by the duckgres Helm chart per environment). The env suffix
	// the control plane uses to name a type=s3bucket Duckling's per-org bucket:
	// posthog-duckling-<compact-org>-<suffix>. Must equal crossplane-config's
	// envSuffix. Empty ⇒ CP does not name buckets (composition derives).
	if v := getenv("DUCKGRES_DUCKLING_BUCKET_SUFFIX"); v != "" {
		ducklingBucketSuffix = v
	}
	if v := getenv("DUCKGRES_WORKER_BACKEND"); v != "" {
		workerBackend = v
	}
	if v := getenv("DUCKGRES_K8S_WORKER_IMAGE"); v != "" {
		k8sWorkerImage = v
	}
	if v := getenv("DUCKGRES_K8S_WORKER_NAMESPACE"); v != "" {
		k8sWorkerNamespace = v
	}
	if v := getenv("DUCKGRES_K8S_CONTROL_PLANE_ID"); v != "" {
		k8sControlPlaneID = v
	}
	if v := getenv("DUCKGRES_K8S_WORKER_PORT"); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			k8sWorkerPort = n
		} else {
			warn("Invalid DUCKGRES_K8S_WORKER_PORT: " + err.Error())
		}
	}
	if v := getenv("DUCKGRES_K8S_WORKER_SECRET"); v != "" {
		k8sWorkerSecret = v
	}
	if v := getenv("DUCKGRES_K8S_WORKER_CONFIGMAP"); v != "" {
		k8sWorkerConfigMap = v
	}
	if v := getenv("DUCKGRES_K8S_WORKER_IMAGE_PULL_POLICY"); v != "" {
		k8sWorkerImagePullPolicy = v
	}
	if v := getenv("DUCKGRES_K8S_WORKER_SERVICE_ACCOUNT"); v != "" {
		k8sWorkerServiceAccount = v
	}
	if v := getenv("DUCKGRES_K8S_WORKER_CPU_REQUEST"); v != "" {
		k8sWorkerCPURequest = v
	}
	if v := getenv("DUCKGRES_K8S_WORKER_MEMORY_REQUEST"); v != "" {
		k8sWorkerMemoryRequest = v
	}
	if v := getenv("DUCKGRES_K8S_WORKER_NODE_SELECTOR"); v != "" {
		k8sWorkerNodeSelector = v
	}
	if v := getenv("DUCKGRES_K8S_WORKER_TOLERATION_KEY"); v != "" {
		k8sWorkerTolerationKey = v
	}
	if v := getenv("DUCKGRES_K8S_WORKER_TOLERATION_VALUE"); v != "" {
		k8sWorkerTolerationValue = v
	}
	// Reshard runner pod shape (env-only, like the other pod-scheduling knobs):
	// the dedicated duckgres-reshard-op-<id> pods' requests=limits. Empty →
	// built-in defaults (2 CPU / 8Gi).
	if v := getenv("DUCKGRES_RESHARD_POD_CPU"); v != "" {
		k8sReshardPodCPU = v
	}
	if v := getenv("DUCKGRES_RESHARD_POD_MEMORY"); v != "" {
		k8sReshardPodMemory = v
	}

	// Connection-string worker-profile config.
	if v := getenv("DUCKGRES_K8S_ALLOW_CLIENT_WORKER_PROFILE"); v != "" {
		if b, err := strconv.ParseBool(v); err == nil {
			k8sAllowClientWorkerProfile = b
		} else {
			warn("Invalid DUCKGRES_K8S_ALLOW_CLIENT_WORKER_PROFILE: " + err.Error())
		}
	}
	if v := getenv("DUCKGRES_K8S_WORKER_PROFILE_MIN_CPU"); v != "" {
		k8sWorkerProfileMinCPU = v
	}
	if v := getenv("DUCKGRES_K8S_WORKER_PROFILE_MAX_CPU"); v != "" {
		k8sWorkerProfileMaxCPU = v
	}
	if v := getenv("DUCKGRES_K8S_WORKER_PROFILE_MIN_MEMORY"); v != "" {
		k8sWorkerProfileMinMemory = v
	}
	if v := getenv("DUCKGRES_K8S_WORKER_PROFILE_MAX_MEMORY"); v != "" {
		k8sWorkerProfileMaxMemory = v
	}
	if v := getenv("DUCKGRES_K8S_WORKER_MAX_TTL"); v != "" {
		if d, err := time.ParseDuration(v); err == nil && d >= 0 {
			k8sWorkerMaxTTL = d
		} else {
			warn("Invalid DUCKGRES_K8S_WORKER_MAX_TTL: " + v)
		}
	}
	if v := getenv("DUCKGRES_K8S_WORKER_DEFAULT_TTL"); v != "" {
		if d, err := time.ParseDuration(v); err == nil && d > 0 {
			k8sWorkerDefaultTTL = d
		} else {
			warn("Invalid DUCKGRES_K8S_WORKER_DEFAULT_TTL: " + v)
		}
	}
	if v := getenv("DUCKGRES_K8S_WORKER_PRIORITY_CLASS"); v != "" {
		k8sWorkerPriorityClassName = v
	}
	if v := getenv("DUCKGRES_K8S_PLACEHOLDER_IMAGE"); v != "" {
		k8sPlaceholderImage = v
	}
	if v := getenv("DUCKGRES_K8S_PLACEHOLDER_PRIORITY_CLASS"); v != "" {
		k8sPlaceholderPriorityClassName = v
	}

	// Exploratory small-worker tier (env-only, like the other pod-shape knobs).
	// See docs/superpowers/specs/2026-08-04-exploratory-worker-tier-design.md.
	if v := getenv("DUCKGRES_EXPLORATORY_TIER_ENABLED"); v != "" {
		if b, err := strconv.ParseBool(v); err == nil {
			k8sExploratoryTierEnabled = b
		} else {
			warn("Invalid DUCKGRES_EXPLORATORY_TIER_ENABLED: " + err.Error())
		}
	}
	if v := getenv("DUCKGRES_EXPLORATORY_WORKER_CPU"); v != "" {
		k8sExploratoryWorkerCPU = v
	}
	if v := getenv("DUCKGRES_EXPLORATORY_WORKER_MEMORY"); v != "" {
		k8sExploratoryWorkerMemory = v
	}
	if v := getenv("DUCKGRES_EXPLORATORY_WORKER_TTL"); v != "" {
		if d, err := time.ParseDuration(v); err == nil && d > 0 {
			k8sExploratoryWorkerTTL = d
		} else {
			warn("Invalid DUCKGRES_EXPLORATORY_WORKER_TTL: " + v)
		}
	}

	if v := getenv("DUCKGRES_AWS_REGION"); v != "" {
		awsRegion = v
	}

	// Query log env vars
	if v := getenv("DUCKGRES_QUERY_LOG_ENABLED"); v != "" {
		if b, err := strconv.ParseBool(v); err == nil {
			cfg.QueryLog.Enabled = b
		} else {
			warn("Invalid DUCKGRES_QUERY_LOG_ENABLED: " + err.Error())
		}
	}
	if v := getenv("DUCKGRES_QUERY_LOG_FLUSH_INTERVAL"); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			cfg.QueryLog.FlushInterval = d
		} else {
			warn("Invalid DUCKGRES_QUERY_LOG_FLUSH_INTERVAL duration: " + err.Error())
		}
	}
	if v := getenv("DUCKGRES_QUERY_LOG_METADATA"); v != "" {
		if b, err := strconv.ParseBool(v); err == nil {
			cfg.QueryLog.Metadata = b
		} else {
			warn("Invalid DUCKGRES_QUERY_LOG_METADATA: " + err.Error())
		}
	}
	if v := getenv("DUCKGRES_QUERY_LOG_START_EVENTS"); v != "" {
		cfg.QueryLog.StartEvents = server.NormalizeQueryStartEvents(v)
	}
	if v := getenv("DUCKGRES_QUERY_LOG_BATCH_SIZE"); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			cfg.QueryLog.BatchSize = n
		} else {
			warn("Invalid DUCKGRES_QUERY_LOG_BATCH_SIZE: " + err.Error())
		}
	}

	if cli.Set["host"] {
		cfg.Host = cli.Host
	}
	if cli.Set["port"] {
		cfg.Port = cli.Port
	}
	if cli.Set["data-dir"] {
		cfg.DataDir = cli.DataDir
	}
	if cli.Set["cert"] {
		cfg.TLSCertFile = cli.CertFile
	}
	if cli.Set["key"] {
		cfg.TLSKeyFile = cli.KeyFile
	}
	if cli.Set["file-persistence"] {
		cfg.FilePersistence = cli.FilePersistence
	}
	if cli.Set["process-isolation"] {
		cfg.ProcessIsolation = cli.ProcessIsolation
	}
	if cli.Set["idle-timeout"] {
		if d, err := time.ParseDuration(cli.IdleTimeout); err == nil {
			cfg.IdleTimeout = d
		} else {
			warn("Invalid --idle-timeout duration: " + err.Error())
		}
	}
	if cli.Set["statement-timeout"] {
		if d, err := time.ParseDuration(cli.StatementTimeout); err == nil {
			cfg.StatementTimeout = d
		} else {
			warn("Invalid --statement-timeout duration: " + err.Error())
		}
	}
	if cli.Set["protocol-memory-budget"] {
		if n, err := parseByteSize(cli.ProtocolMemoryBudget); err == nil {
			cfg.ProtocolMemoryBudget = n
		} else {
			warn("Invalid --protocol-memory-budget: " + err.Error())
		}
	}
	if cli.Set["max-wire-message-size"] {
		if n, err := parseByteSize(cli.MaxWireMessageSize); err == nil {
			cfg.MaxWireMessageSize = n
		} else {
			warn("Invalid --max-wire-message-size: " + err.Error())
		}
	}
	if cli.Set["session-init-timeout"] {
		if d, err := time.ParseDuration(cli.SessionInitTimeout); err == nil {
			cfg.SessionInitTimeout = d
		} else {
			warn("Invalid --session-init-timeout duration: " + err.Error())
		}
	}
	if cli.Set["memory-limit"] {
		cfg.MemoryLimit = cli.MemoryLimit
	}
	if cli.Set["threads"] {
		cfg.Threads = cli.Threads
	}
	if cli.Set["memory-budget"] {
		cfg.MemoryBudget = cli.MemoryBudget
	}
	if cli.Set["memory-rebalance"] {
		cfg.MemoryRebalance = cli.MemoryRebalance
	}
	if cli.Set["ducklake-delta-catalog-enabled"] {
		cfg.DuckLake.DeltaCatalogEnabled = cli.DuckLakeDeltaCatalogEnabled
	}
	if cli.Set["ducklake-delta-catalog-path"] {
		cfg.DuckLake.DeltaCatalogPath = cli.DuckLakeDeltaCatalogPath
	}
	if cli.Set["ducklake-default-spec-version"] {
		cfg.DuckLake.SpecVersion = cli.DuckLakeDefaultSpecVersion
	}
	if cli.Set["process-min-workers"] {
		processMinWorkers = cli.ProcessMinWorkers
	}
	if cli.Set["process-max-workers"] {
		processMaxWorkers = cli.ProcessMaxWorkers
	}
	if cli.Set["process-retire-on-session-end"] {
		processRetireOnSessionEnd = cli.ProcessRetireOnSessionEnd
	}
	if cli.Set["worker-queue-timeout"] {
		if d, err := time.ParseDuration(cli.WorkerQueueTimeout); err == nil {
			workerQueueTimeout = d
		} else {
			warn("Invalid --worker-queue-timeout duration: " + err.Error())
		}
	}
	if cli.Set["admission-reclaimer-max-reservations"] {
		if cli.AdmissionReclaimerMaxReservations > 0 {
			admissionReclaimerMaxReservations = cli.AdmissionReclaimerMaxReservations
		} else {
			warn("--admission-reclaimer-max-reservations must be > 0")
		}
	}
	if cli.Set["worker-idle-timeout"] {
		if d, err := time.ParseDuration(cli.WorkerIdleTimeout); err == nil {
			workerIdleTimeout = d
		} else {
			warn("Invalid --worker-idle-timeout duration: " + err.Error())
		}
	}
	if cli.Set["handover-drain-timeout"] {
		if d, err := time.ParseDuration(cli.HandoverDrainTimeout); err == nil {
			handoverDrainTimeout = d
		} else {
			warn("Invalid --handover-drain-timeout duration: " + err.Error())
		}
	}
	if cli.Set["acme-domain"] {
		cfg.ACMEDomain = cli.ACMEDomain
	}
	if cli.Set["acme-email"] {
		cfg.ACMEEmail = cli.ACMEEmail
	}
	if cli.Set["acme-cache-dir"] {
		cfg.ACMECacheDir = cli.ACMECacheDir
	}
	if cli.Set["acme-dns-provider"] {
		cfg.ACMEDNSProvider = cli.ACMEDNSProvider
	}
	if cli.Set["acme-dns-zone-id"] {
		cfg.ACMEDNSZoneID = cli.ACMEDNSZoneID
	}
	if cli.Set["max-connections"] {
		cfg.RateLimit.MaxConnections = cli.MaxConnections
	}
	if cli.Set["config-store"] {
		configStoreConn = cli.ConfigStoreConn
	}
	if cli.Set["config-poll-interval"] {
		if d, err := time.ParseDuration(cli.ConfigPollInterval); err == nil {
			configPollInterval = d
		} else {
			warn("Invalid --config-poll-interval duration: " + err.Error())
		}
	}
	if cli.Set["internal-secret"] {
		internalSecret = cli.InternalSecret
	}
	if cli.Set["internal-secret-fallbacks"] {
		// An explicitly-set empty flag clears env-provided fallbacks
		// (splitAndTrim("") == nil), same semantics as posthog's
		// JWT_SIGNING_KEY_FALLBACKS.
		internalSecretFallbacks = splitAndTrim(cli.InternalSecretFallbacks, ",")
	}
	if cli.Set["read-only-secret"] {
		readOnlySecret = cli.ReadOnlySecret
	}
	if cli.Set["read-only-secret-fallbacks"] {
		// Same explicit-empty-clears semantics as internal-secret-fallbacks.
		readOnlySecretFallbacks = splitAndTrim(cli.ReadOnlySecretFallbacks, ",")
	}
	if cli.Set["sni-routing-mode"] {
		sniRoutingMode = cli.SNIRoutingMode
	}
	// Identity in multi-tenant mode is derived solely from the managed hostname
	// (SNI) + username; the database name no longer routes. Default to enforcing
	// managed SNI so unresolvable hostnames are rejected. (Consulted only on the
	// configStore-backed multi-tenant path; standalone/process backends ignore it.)
	if sniRoutingMode == "" {
		sniRoutingMode = "enforce"
	}
	if cli.Set["managed-hostname-suffixes"] {
		managedHostnameSuffixes = splitAndTrim(cli.ManagedHostnameSuffixes, ",")
	}
	if cli.Set["worker-backend"] {
		workerBackend = cli.WorkerBackend
	}
	if cli.Set["k8s-worker-image"] {
		k8sWorkerImage = cli.K8sWorkerImage
	}
	if cli.Set["k8s-worker-namespace"] {
		k8sWorkerNamespace = cli.K8sWorkerNamespace
	}
	if cli.Set["k8s-control-plane-id"] {
		k8sControlPlaneID = cli.K8sControlPlaneID
	}
	if cli.Set["k8s-worker-port"] {
		k8sWorkerPort = cli.K8sWorkerPort
	}
	if cli.Set["k8s-worker-secret"] {
		k8sWorkerSecret = cli.K8sWorkerSecret
	}
	if cli.Set["k8s-worker-configmap"] {
		k8sWorkerConfigMap = cli.K8sWorkerConfigMap
	}
	if cli.Set["k8s-worker-image-pull-policy"] {
		k8sWorkerImagePullPolicy = cli.K8sWorkerImagePullPolicy
	}
	if cli.Set["k8s-worker-service-account"] {
		k8sWorkerServiceAccount = cli.K8sWorkerServiceAccount
	}
	if cli.Set["aws-region"] {
		awsRegion = cli.AWSRegion
	}
	if cli.Set["query-log"] {
		cfg.QueryLog.Enabled = cli.QueryLog
	}

	if cfg.FilePersistence && cfg.DataDir == "" {
		warn("file_persistence is enabled but data_dir is empty; disabling file persistence")
		cfg.FilePersistence = false
	}

	if cfg.ACMEDNSProvider != "" {
		provider := strings.ToLower(cfg.ACMEDNSProvider)
		if provider != "route53" {
			warn("Unsupported ACME DNS provider: " + cfg.ACMEDNSProvider + " (only 'route53' is supported); disabling DNS-01")
			cfg.ACMEDNSProvider = ""
			cfg.ACMEDNSZoneID = ""
		} else {
			cfg.ACMEDNSProvider = provider
			if cfg.ACMEDomain == "" {
				warn("ACME DNS provider is set but ACME domain is empty; disabling DNS-01")
				cfg.ACMEDNSProvider = ""
				cfg.ACMEDNSZoneID = ""
			} else if cfg.ACMEDNSZoneID == "" {
				warn("ACME DNS provider 'route53' requires ACME DNS zone ID; disabling DNS-01")
				cfg.ACMEDNSProvider = ""
			}
		}
	} else if cfg.ACMEDNSZoneID != "" {
		warn("ACME DNS zone ID is set without ACME DNS provider; ignoring zone ID")
		cfg.ACMEDNSZoneID = ""
	}

	// Validate memory_limit format if explicitly set
	if cfg.MemoryLimit != "" && !server.ValidateMemoryLimit(cfg.MemoryLimit) {
		warn("Invalid memory_limit format: " + cfg.MemoryLimit + " (expected e.g. '4GB', '512MB')")
		cfg.MemoryLimit = "" // fall back to auto-detection
	}

	// Validate memory_budget format if explicitly set
	if cfg.MemoryBudget != "" && !server.ValidateMemoryLimit(cfg.MemoryBudget) {
		warn("Invalid memory_budget format: " + cfg.MemoryBudget + " (expected e.g. '24GB', '512MB')")
		cfg.MemoryBudget = "" // fall back to auto-detection
	}

	if cfg.QueryLog.FlushInterval <= 0 {
		warn("DUCKGRES_QUERY_LOG_FLUSH_INTERVAL must be > 0; using default")
		cfg.QueryLog.FlushInterval = defaultQueryLog.FlushInterval
	}
	// An empty value means the config predates start events; normalize rather
	// than leaving a zero value that would read as "off".
	cfg.QueryLog.StartEvents = server.NormalizeQueryStartEvents(string(cfg.QueryLog.StartEvents))
	if cfg.QueryLog.BatchSize <= 0 {
		warn("DUCKGRES_QUERY_LOG_BATCH_SIZE must be > 0; using default")
		cfg.QueryLog.BatchSize = defaultQueryLog.BatchSize
	}
	if cfg.DuckLake.DeltaCatalogEnabled && cfg.DuckLake.DeltaCatalogPath == "" {
		cfg.DuckLake.DeltaCatalogPath = ducklake.DefaultDeltaCatalogPath(cfg.DuckLake)
	}

	cfg.ProtocolMemoryBudget, cfg.MaxWireMessageSize = validateProtocolLimits(cfg.ProtocolMemoryBudget, cfg.MaxWireMessageSize, warn)

	return Resolved{
		Server:                          cfg,
		ProcessMinWorkers:               processMinWorkers,
		ProcessMaxWorkers:               processMaxWorkers,
		ProcessRetireOnSessionEnd:       processRetireOnSessionEnd,
		SessionInitTimeout:              cfg.SessionInitTimeout,
		StatementTimeout:                cfg.StatementTimeout,
		WorkerQueueTimeout:              workerQueueTimeout,
		WorkerIdleTimeout:               workerIdleTimeout,
		HandoverDrainTimeout:            handoverDrainTimeout,
		WorkerBackend:                   workerBackend,
		K8sWorkerImage:                  k8sWorkerImage,
		K8sWorkerNamespace:              k8sWorkerNamespace,
		K8sControlPlaneID:               k8sControlPlaneID,
		K8sWorkerPort:                   k8sWorkerPort,
		K8sWorkerSecret:                 k8sWorkerSecret,
		K8sWorkerConfigMap:              k8sWorkerConfigMap,
		K8sWorkerImagePullPolicy:        k8sWorkerImagePullPolicy,
		K8sWorkerServiceAccount:         k8sWorkerServiceAccount,
		K8sWorkerCPURequest:             k8sWorkerCPURequest,
		K8sWorkerMemoryRequest:          k8sWorkerMemoryRequest,
		K8sWorkerNodeSelector:           k8sWorkerNodeSelector,
		K8sWorkerTolerationKey:          k8sWorkerTolerationKey,
		K8sWorkerTolerationValue:        k8sWorkerTolerationValue,
		K8sAllowClientWorkerProfile:     k8sAllowClientWorkerProfile,
		K8sWorkerPriorityClassName:      k8sWorkerPriorityClassName,
		K8sPlaceholderImage:             k8sPlaceholderImage,
		K8sPlaceholderPriorityClassName: k8sPlaceholderPriorityClassName,
		K8sWorkerProfileMinCPU:          k8sWorkerProfileMinCPU,
		K8sWorkerProfileMaxCPU:          k8sWorkerProfileMaxCPU,
		K8sWorkerProfileMinMemory:       k8sWorkerProfileMinMemory,
		K8sWorkerProfileMaxMemory:       k8sWorkerProfileMaxMemory,
		K8sWorkerMaxTTL:                 k8sWorkerMaxTTL,
		K8sWorkerDefaultTTL:             k8sWorkerDefaultTTL,
		K8sExploratoryTierEnabled:       k8sExploratoryTierEnabled,
		K8sExploratoryWorkerCPU:         k8sExploratoryWorkerCPU,
		K8sExploratoryWorkerMemory:      k8sExploratoryWorkerMemory,
		K8sExploratoryWorkerTTL:         k8sExploratoryWorkerTTL,
		K8sReshardPodCPU:                k8sReshardPodCPU,
		K8sReshardPodMemory:             k8sReshardPodMemory,
		AWSRegion:                       awsRegion,
		ConfigStoreConn:                 configStoreConn,
		ConfigPollInterval:              configPollInterval,
		InternalSecret:                  internalSecret,
		InternalSecretFallbacks:         internalSecretFallbacks,
		ReadOnlySecret:                  readOnlySecret,
		ReadOnlySecretFallbacks:         readOnlySecretFallbacks,
		UserSecretKey:                   userSecretKey,
		SNIRoutingMode:                  sniRoutingMode,
		ManagedHostnameSuffixes:         managedHostnameSuffixes,
		MetadataHostnameSuffixes:        metadataHostnameSuffixes,
		MetadataProxyMaxConns:           metadataProxyMaxConnections,
		DucklingBucketSuffix:            ducklingBucketSuffix,
		DuckLakeDefaultSpecVersion:      cfg.DuckLake.SpecVersion,

		AdmissionReclaimerMaxReservations: admissionReclaimerMaxReservations,
	}
}

// splitAndTrim splits s on sep, trims whitespace from each part, and drops
// any empty resulting strings.
func splitAndTrim(s, sep string) []string {
	if s == "" {
		return nil
	}
	raw := strings.Split(s, sep)
	out := make([]string, 0, len(raw))
	for _, p := range raw {
		if t := strings.TrimSpace(p); t != "" {
			out = append(out, t)
		}
	}
	return out
}
