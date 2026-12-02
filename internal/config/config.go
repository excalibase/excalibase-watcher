package config

import (
	"errors"
	"fmt"
	"os"
	"regexp"
	"strings"
	"unicode"

	"github.com/spf13/viper"
)

type Config struct {
	Postgres PostgresConfig `mapstructure:"postgres"`
	MySQL    MySQLConfig    `mapstructure:"mysql"`
	NATS     NATSConfig     `mapstructure:"nats"`
	Health   HealthConfig   `mapstructure:"health"`
	Metrics  MetricsConfig  `mapstructure:"metrics"`
}

type PostgresConfig struct {
	Enabled            bool     `mapstructure:"enabled"`
	URL                string   `mapstructure:"url"`
	Username           string   `mapstructure:"username"`
	Password           string   `mapstructure:"password"`
	SlotName           string   `mapstructure:"slot_name"`
	PublicationName    string   `mapstructure:"publication_name"`
	CreateSlot         bool     `mapstructure:"create_slot"`
	CreatePublication  bool     `mapstructure:"create_publication"`
	Tables             []string `mapstructure:"tables"`
	SnapshotMode       string   `mapstructure:"snapshot_mode"`
	SnapshotChunkSize  int      `mapstructure:"snapshot_chunk_size"`
	SnapshotBackupFile string   `mapstructure:"snapshot_backup_file"`
	SnapshotStartLSN   string   `mapstructure:"snapshot_start_lsn"`
	CaptureDDL         bool     `mapstructure:"capture_ddl"`
	SchemaHistoryDir   string   `mapstructure:"schema_history_dir"`
	// SlotStatsIntervalSeconds is how often pg_replication_slots is sampled for
	// the cdc_slot_* gauges and cdc_lag_seconds is refreshed.
	SlotStatsIntervalSeconds int `mapstructure:"slot_stats_interval_seconds"`
	// OwnerID identifies this watcher in the slot owner registry (default: hostname).
	OwnerID     string            `mapstructure:"owner_id"`
	SlotCleanup SlotCleanupConfig `mapstructure:"slot_cleanup"`
	// Mode is "" for plain PostgreSQL rows or "documentdb" to publish
	// DocumentDB's collections as MongoDB documents.
	Mode string `mapstructure:"mode"`
	// NamesBucket and NamesReplicas keep, in document mode, the map of
	// collection ids to names together with the position it is as of.
	NamesBucket   string `mapstructure:"names_bucket"`
	NamesReplicas int    `mapstructure:"names_replicas"`
}

// ModeDocumentDB is Postgres.Mode for a DocumentDB cluster.
const ModeDocumentDB = "documentdb"

// SlotCleanupConfig controls orphaned replication slot detection and removal.
type SlotCleanupConfig struct {
	Enabled           bool `mapstructure:"enabled"`
	IntervalMinutes   int  `mapstructure:"interval_minutes"`
	StaleAfterMinutes int  `mapstructure:"stale_after_minutes"`
	// RetainedWALThresholdBytes: only slots retaining more WAL than this are dropped; 0 = any.
	RetainedWALThresholdBytes int64 `mapstructure:"retained_wal_threshold_bytes"`
	DryRun                    bool  `mapstructure:"dry_run"`
	// SlotPattern: only slots whose name matches this regexp are ever considered.
	SlotPattern      string `mapstructure:"slot_pattern"`
	HeartbeatSeconds int    `mapstructure:"heartbeat_seconds"`
}

type MySQLConfig struct {
	Enabled            bool     `mapstructure:"enabled"`
	Host               string   `mapstructure:"host"`
	Username           string   `mapstructure:"username"`
	Password           string   `mapstructure:"password"`
	Schema             string   `mapstructure:"schema"`
	Tables             []string `mapstructure:"tables"`
	SnapshotMode       string   `mapstructure:"snapshot_mode"`
	SnapshotChunkSize  int      `mapstructure:"snapshot_chunk_size"`
	SnapshotBackupFile string   `mapstructure:"snapshot_backup_file"`
	// OffsetFile keeps the resume offset in a file (needs a volume that
	// outlives the pod). Empty keeps it in the NATS JetStream bucket
	// OffsetBucket instead, which is what Kubernetes wants.
	OffsetFile   string `mapstructure:"offset_file"`
	OffsetBucket string `mapstructure:"offset_bucket"`
	// OffsetReplicas is how many NATS servers keep the offset bucket (1 to 5).
	// A cluster with fewer servers gets the most it can hold.
	OffsetReplicas int `mapstructure:"offset_replicas"`
	// ResetOffset is a token. A start that sees a token it has not used yet
	// discards the saved offset and streams from the server's current
	// position: the way out of a purged, lost or foreign offset. The token is
	// stored with the offset, so leaving it set does not reset again.
	ResetOffset string `mapstructure:"reset_offset"`
	// CACert is the PEM of the CA the server's certificate is signed by. The
	// watcher connects only over TLS verified against it (EXC-589).
	CACert string `mapstructure:"ca_cert"`
}

type NATSConfig struct {
	Enabled       bool   `mapstructure:"enabled"`
	URL           string `mapstructure:"url"`
	StreamName    string `mapstructure:"stream_name"`
	SubjectPrefix string `mapstructure:"subject_prefix"`
	MaxAgeMinutes int    `mapstructure:"max_age_minutes"`
	Storage       string `mapstructure:"storage"`
	// Username/Password authenticate this watcher to a NATS server that
	// scopes publish permissions per principal. Blank connects anonymously.
	Username string `mapstructure:"username"`
	Password string `mapstructure:"password"`
	// InboxPrefix is the request/reply subject space this principal is
	// allowed to subscribe to. It must match what the server grants,
	// otherwise JetStream publish acks never arrive. Blank keeps the
	// client default (_INBOX).
	InboxPrefix string `mapstructure:"inbox_prefix"`
}

type HealthConfig struct {
	Port        int    `mapstructure:"port"`
	BindAddress string `mapstructure:"bind_address"`
}

type MetricsConfig struct {
	Enabled bool `mapstructure:"enabled"`
}

func Load(cfgFile string) (*Config, error) {
	v := viper.New()

	// Defaults — Postgres
	v.SetDefault("postgres.slot_name", "cdc_slot")
	v.SetDefault("postgres.publication_name", "cdc_publication")
	v.SetDefault("postgres.create_slot", true)
	v.SetDefault("postgres.create_publication", true)
	v.SetDefault("postgres.snapshot_mode", "none")
	v.SetDefault("postgres.snapshot_chunk_size", 10000)
	v.SetDefault("postgres.slot_stats_interval_seconds", 15)
	v.SetDefault("postgres.owner_id", defaultOwnerID())
	v.SetDefault("postgres.names_bucket", "WATCHER_PG_NAMES")
	v.SetDefault("postgres.names_replicas", 3)
	v.SetDefault("postgres.slot_cleanup.enabled", true)
	v.SetDefault("postgres.slot_cleanup.interval_minutes", 10)
	v.SetDefault("postgres.slot_cleanup.stale_after_minutes", 30)
	v.SetDefault("postgres.slot_cleanup.retained_wal_threshold_bytes", 0)
	v.SetDefault("postgres.slot_cleanup.dry_run", false)
	v.SetDefault("postgres.slot_cleanup.slot_pattern", "^cdc_")
	v.SetDefault("postgres.slot_cleanup.heartbeat_seconds", 30)

	// Defaults — MySQL
	v.SetDefault("mysql.enabled", false)
	v.SetDefault("mysql.snapshot_mode", "none")
	v.SetDefault("mysql.snapshot_chunk_size", 10000)
	v.SetDefault("mysql.offset_bucket", "WATCHER_MYSQL_OFFSETS")
	v.SetDefault("mysql.offset_replicas", 3)

	// Defaults — NATS
	v.SetDefault("nats.enabled", true)
	v.SetDefault("nats.url", "nats://localhost:4222")
	v.SetDefault("nats.stream_name", "CDC")
	v.SetDefault("nats.subject_prefix", "cdc")
	v.SetDefault("nats.max_age_minutes", 5)
	v.SetDefault("nats.storage", "memory")

	// Defaults — Health
	v.SetDefault("health.port", 8080)
	v.SetDefault("health.bind_address", "127.0.0.1")

	// Defaults — Metrics
	v.SetDefault("metrics.enabled", true)

	// Read config file
	v.SetConfigFile(cfgFile)
	if err := v.ReadInConfig(); err != nil {
		return nil, fmt.Errorf("reading config: %w", err)
	}

	// Env var override: WATCHER_POSTGRES_URL -> postgres.url
	v.SetEnvPrefix("WATCHER")
	v.SetEnvKeyReplacer(strings.NewReplacer(".", "_"))
	v.AutomaticEnv()

	// Explicit bindings for sensitive fields to ensure env vars override config file
	v.BindEnv("postgres.url", "WATCHER_POSTGRES_URL")
	v.BindEnv("postgres.username", "WATCHER_POSTGRES_USERNAME")
	v.BindEnv("postgres.password", "WATCHER_POSTGRES_PASSWORD")
	v.BindEnv("postgres.mode", "WATCHER_POSTGRES_MODE")
	v.BindEnv("postgres.names_bucket", "WATCHER_POSTGRES_NAMES_BUCKET")
	v.BindEnv("postgres.names_replicas", "WATCHER_POSTGRES_NAMES_REPLICAS")
	v.BindEnv("mysql.host", "WATCHER_MYSQL_HOST")
	v.BindEnv("mysql.username", "WATCHER_MYSQL_USERNAME")
	v.BindEnv("mysql.password", "WATCHER_MYSQL_PASSWORD")
	v.BindEnv("mysql.ca_cert", "WATCHER_MYSQL_CA_CERT")
	v.BindEnv("mysql.reset_offset", "WATCHER_MYSQL_RESET_OFFSET")
	v.BindEnv("mysql.offset_bucket", "WATCHER_MYSQL_OFFSET_BUCKET")
	v.BindEnv("mysql.offset_replicas", "WATCHER_MYSQL_OFFSET_REPLICAS")
	v.BindEnv("nats.url", "WATCHER_NATS_URL")
	v.BindEnv("nats.username", "WATCHER_NATS_USERNAME")
	v.BindEnv("nats.password", "WATCHER_NATS_PASSWORD")
	v.BindEnv("nats.inbox_prefix", "WATCHER_NATS_INBOX_PREFIX")

	var cfg Config
	if err := v.Unmarshal(&cfg); err != nil {
		return nil, fmt.Errorf("unmarshaling config: %w", err)
	}

	if err := ValidateSnapshotMode(cfg.Postgres.SnapshotMode); err != nil {
		return nil, fmt.Errorf("postgres: %w", err)
	}
	if err := ValidateSnapshotMode(cfg.MySQL.SnapshotMode); err != nil {
		return nil, fmt.Errorf("mysql: %w", err)
	}

	if err := validatePostgresMode(cfg.Postgres); err != nil {
		return nil, err
	}

	if cfg.MySQL.Enabled {
		if !bucketName.MatchString(cfg.MySQL.OffsetBucket) {
			return nil, fmt.Errorf("mysql: invalid offset_bucket %q: use letters, digits, - and _", cfg.MySQL.OffsetBucket)
		}
		if cfg.MySQL.OffsetReplicas < 1 || cfg.MySQL.OffsetReplicas > 5 {
			return nil, fmt.Errorf("mysql: offset_replicas %d: must be 1 to 5", cfg.MySQL.OffsetReplicas)
		}
	}

	if err := ValidateSubjectPrefix(cfg.NATS.SubjectPrefix); err != nil {
		return nil, fmt.Errorf("nats: %w", err)
	}

	return &cfg, nil
}

func validatePostgresMode(pg PostgresConfig) error {
	switch pg.Mode {
	case "":
		return nil
	case ModeDocumentDB:
	default:
		return fmt.Errorf("postgres: unknown mode %q (use %q or leave it empty)", pg.Mode, ModeDocumentDB)
	}
	if pg.CreatePublication || pg.CaptureDDL || (pg.SnapshotMode != "" && pg.SnapshotMode != "none") {
		return errors.New("postgres: documentdb mode needs create_publication off, capture_ddl off and snapshot_mode none: " +
			"the publication is provisioned, and no table outside the collections may be read")
	}
	if !bucketName.MatchString(pg.NamesBucket) {
		return fmt.Errorf("postgres: invalid names_bucket %q: use letters, digits, - and _", pg.NamesBucket)
	}
	if pg.NamesReplicas < 1 || pg.NamesReplicas > 5 {
		return fmt.Errorf("postgres: names_replicas %d: must be 1 to 5", pg.NamesReplicas)
	}
	return nil
}

var bucketName = regexp.MustCompile(`^[A-Za-z0-9_-]+$`)

// ValidateSubjectPrefix refuses a prefix no event could be published under, so
// a typo stops the watcher at startup instead of dropping every event.
func ValidateSubjectPrefix(prefix string) error {
	if prefix == "" {
		return fmt.Errorf("subject_prefix is empty")
	}
	for _, r := range prefix {
		if unicode.IsSpace(r) || unicode.IsControl(r) || r == '*' || r == '>' {
			return fmt.Errorf("invalid subject_prefix %q: whitespace, control characters and wildcards are not allowed", prefix)
		}
	}
	if strings.HasPrefix(prefix, ".") || strings.HasSuffix(prefix, ".") || strings.Contains(prefix, "..") {
		return fmt.Errorf("invalid subject_prefix %q: empty token", prefix)
	}
	return nil
}

func defaultOwnerID() string {
	host, err := os.Hostname()
	if err != nil || host == "" {
		return "watcher"
	}
	return host
}

func ValidateSnapshotMode(mode string) error {
	switch mode {
	case "", "none", "chunked", "backup_file":
		return nil
	default:
		return fmt.Errorf("invalid snapshot_mode %q: must be none, chunked, or backup_file", mode)
	}
}
