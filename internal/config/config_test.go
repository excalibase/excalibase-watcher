package config

import (
	"os"
	"path/filepath"
	"strconv"
	"testing"
)

func TestLoadFromYAML(t *testing.T) {
	dir := t.TempDir()
	cfgFile := filepath.Join(dir, "config.yaml")
	yaml := `
postgres:
  enabled: true
  url: "postgres://localhost:5432/mydb?replication=database"
  username: pguser
  password: pgpass
  slot_name: my_slot
  publication_name: my_pub
  create_slot: false
  create_publication: false
  tables:
    - users
    - orders
  snapshot_mode: chunked
  snapshot_chunk_size: 5000
  capture_ddl: true
  schema_history_dir: /tmp/schema

mysql:
  enabled: true
  host: "localhost:3307"
  username: root
  password: secret
  schema: mydb
  tables:
    - products
  snapshot_mode: backup_file
  snapshot_chunk_size: 2000
  snapshot_backup_file: /tmp/dump.sql
  offset_file: /tmp/offset.json

nats:
  enabled: true
  url: "nats://nats.example.com:4222"
  stream_name: MY_CDC
  subject_prefix: events
  max_age_minutes: 30
  storage: file

health:
  port: 9090

metrics:
  enabled: false
`
	if err := os.WriteFile(cfgFile, []byte(yaml), 0644); err != nil {
		t.Fatal(err)
	}

	cfg, err := Load(cfgFile)
	if err != nil {
		t.Fatalf("Load() error: %v", err)
	}

	// Postgres
	if !cfg.Postgres.Enabled {
		t.Error("postgres.enabled should be true")
	}
	if cfg.Postgres.URL != "postgres://localhost:5432/mydb?replication=database" {
		t.Errorf("postgres.url = %q", cfg.Postgres.URL)
	}
	if cfg.Postgres.Username != "pguser" {
		t.Errorf("postgres.username = %q", cfg.Postgres.Username)
	}
	if cfg.Postgres.Password != "pgpass" {
		t.Errorf("postgres.password = %q", cfg.Postgres.Password)
	}
	if cfg.Postgres.SlotName != "my_slot" {
		t.Errorf("postgres.slot_name = %q", cfg.Postgres.SlotName)
	}
	if cfg.Postgres.PublicationName != "my_pub" {
		t.Errorf("postgres.publication_name = %q", cfg.Postgres.PublicationName)
	}
	if cfg.Postgres.CreateSlot {
		t.Error("postgres.create_slot should be false")
	}
	if cfg.Postgres.CreatePublication {
		t.Error("postgres.create_publication should be false")
	}
	if len(cfg.Postgres.Tables) != 2 || cfg.Postgres.Tables[0] != "users" {
		t.Errorf("postgres.tables = %v", cfg.Postgres.Tables)
	}
	if cfg.Postgres.SnapshotMode != "chunked" {
		t.Errorf("postgres.snapshot_mode = %q", cfg.Postgres.SnapshotMode)
	}
	if cfg.Postgres.SnapshotChunkSize != 5000 {
		t.Errorf("postgres.snapshot_chunk_size = %d", cfg.Postgres.SnapshotChunkSize)
	}
	if !cfg.Postgres.CaptureDDL {
		t.Error("postgres.capture_ddl should be true")
	}
	if cfg.Postgres.SchemaHistoryDir != "/tmp/schema" {
		t.Errorf("postgres.schema_history_dir = %q", cfg.Postgres.SchemaHistoryDir)
	}

	// MySQL
	if !cfg.MySQL.Enabled {
		t.Error("mysql.enabled should be true")
	}
	if cfg.MySQL.Host != "localhost:3307" {
		t.Errorf("mysql.host = %q", cfg.MySQL.Host)
	}
	if cfg.MySQL.Schema != "mydb" {
		t.Errorf("mysql.schema = %q", cfg.MySQL.Schema)
	}
	if len(cfg.MySQL.Tables) != 1 || cfg.MySQL.Tables[0] != "products" {
		t.Errorf("mysql.tables = %v", cfg.MySQL.Tables)
	}
	if cfg.MySQL.SnapshotMode != "backup_file" {
		t.Errorf("mysql.snapshot_mode = %q", cfg.MySQL.SnapshotMode)
	}
	if cfg.MySQL.SnapshotBackupFile != "/tmp/dump.sql" {
		t.Errorf("mysql.snapshot_backup_file = %q", cfg.MySQL.SnapshotBackupFile)
	}
	if cfg.MySQL.OffsetFile != "/tmp/offset.json" {
		t.Errorf("mysql.offset_file = %q", cfg.MySQL.OffsetFile)
	}

	// NATS
	if !cfg.NATS.Enabled {
		t.Error("nats.enabled should be true")
	}
	if cfg.NATS.URL != "nats://nats.example.com:4222" {
		t.Errorf("nats.url = %q", cfg.NATS.URL)
	}
	if cfg.NATS.StreamName != "MY_CDC" {
		t.Errorf("nats.stream_name = %q", cfg.NATS.StreamName)
	}
	if cfg.NATS.SubjectPrefix != "events" {
		t.Errorf("nats.subject_prefix = %q", cfg.NATS.SubjectPrefix)
	}
	if cfg.NATS.MaxAgeMinutes != 30 {
		t.Errorf("nats.max_age_minutes = %d", cfg.NATS.MaxAgeMinutes)
	}
	if cfg.NATS.Storage != "file" {
		t.Errorf("nats.storage = %q", cfg.NATS.Storage)
	}

	// Health
	if cfg.Health.Port != 9090 {
		t.Errorf("health.port = %d", cfg.Health.Port)
	}

	// Metrics
	if cfg.Metrics.Enabled {
		t.Error("metrics.enabled should be false")
	}
}

func TestDefaults(t *testing.T) {
	dir := t.TempDir()
	cfgFile := filepath.Join(dir, "config.yaml")
	// Minimal config — all defaults should apply
	yaml := `
postgres:
  url: "postgres://localhost:5432/mydb"
  username: pg
  password: pg
`
	if err := os.WriteFile(cfgFile, []byte(yaml), 0644); err != nil {
		t.Fatal(err)
	}

	cfg, err := Load(cfgFile)
	if err != nil {
		t.Fatalf("Load() error: %v", err)
	}

	// Postgres defaults
	if cfg.Postgres.SlotName != "cdc_slot" {
		t.Errorf("default slot_name = %q, want cdc_slot", cfg.Postgres.SlotName)
	}
	if cfg.Postgres.PublicationName != "cdc_publication" {
		t.Errorf("default publication_name = %q, want cdc_publication", cfg.Postgres.PublicationName)
	}
	if !cfg.Postgres.CreateSlot {
		t.Error("default create_slot should be true")
	}
	if !cfg.Postgres.CreatePublication {
		t.Error("default create_publication should be true")
	}
	if cfg.Postgres.SnapshotMode != "none" {
		t.Errorf("default snapshot_mode = %q, want none", cfg.Postgres.SnapshotMode)
	}
	if cfg.Postgres.SnapshotChunkSize != 10000 {
		t.Errorf("default snapshot_chunk_size = %d, want 10000", cfg.Postgres.SnapshotChunkSize)
	}

	// MySQL defaults
	if cfg.MySQL.Enabled {
		t.Error("default mysql.enabled should be false")
	}
	if cfg.MySQL.SnapshotChunkSize != 10000 {
		t.Errorf("default mysql.snapshot_chunk_size = %d, want 10000", cfg.MySQL.SnapshotChunkSize)
	}

	// NATS defaults
	if cfg.NATS.URL != "nats://localhost:4222" {
		t.Errorf("default nats.url = %q", cfg.NATS.URL)
	}
	if cfg.NATS.StreamName != "CDC" {
		t.Errorf("default nats.stream_name = %q", cfg.NATS.StreamName)
	}
	if cfg.NATS.SubjectPrefix != "cdc" {
		t.Errorf("default nats.subject_prefix = %q", cfg.NATS.SubjectPrefix)
	}
	if cfg.NATS.MaxAgeMinutes != 5 {
		t.Errorf("default nats.max_age_minutes = %d", cfg.NATS.MaxAgeMinutes)
	}
	if cfg.NATS.Storage != "memory" {
		t.Errorf("default nats.storage = %q", cfg.NATS.Storage)
	}
	if !cfg.NATS.Enabled {
		t.Error("default nats.enabled should be true")
	}

	// Health default
	if cfg.Health.Port != 8080 {
		t.Errorf("default health.port = %d, want 8080", cfg.Health.Port)
	}

	// Metrics default
	if !cfg.Metrics.Enabled {
		t.Error("default metrics.enabled should be true")
	}
}

func TestEnvOverride(t *testing.T) {
	dir := t.TempDir()
	cfgFile := filepath.Join(dir, "config.yaml")
	yaml := `
postgres:
  url: "postgres://localhost:5432/mydb"
  username: pg
  password: pg
`
	if err := os.WriteFile(cfgFile, []byte(yaml), 0644); err != nil {
		t.Fatal(err)
	}

	t.Setenv("WATCHER_POSTGRES_URL", "postgres://override:5432/other")
	t.Setenv("WATCHER_NATS_STREAM_NAME", "OVERRIDE_STREAM")

	cfg, err := Load(cfgFile)
	if err != nil {
		t.Fatalf("Load() error: %v", err)
	}

	if cfg.Postgres.URL != "postgres://override:5432/other" {
		t.Errorf("env override postgres.url = %q", cfg.Postgres.URL)
	}
	if cfg.NATS.StreamName != "OVERRIDE_STREAM" {
		t.Errorf("env override nats.stream_name = %q", cfg.NATS.StreamName)
	}
}

func TestValidateSnapshotMode(t *testing.T) {
	tests := []struct {
		mode  string
		valid bool
	}{
		{"none", true},
		{"chunked", true},
		{"backup_file", true},
		{"invalid", false},
		{"", true}, // empty treated as none
	}

	for _, tt := range tests {
		t.Run(tt.mode, func(t *testing.T) {
			err := ValidateSnapshotMode(tt.mode)
			if tt.valid && err != nil {
				t.Errorf("ValidateSnapshotMode(%q) unexpected error: %v", tt.mode, err)
			}
			if !tt.valid && err == nil {
				t.Errorf("ValidateSnapshotMode(%q) expected error", tt.mode)
			}
		})
	}
}

func TestSlotStatsIntervalDefault(t *testing.T) {
	dir := t.TempDir()
	cfgFile := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(cfgFile, []byte("postgres:\n  enabled: true\n"), 0644); err != nil {
		t.Fatal(err)
	}
	cfg, err := Load(cfgFile)
	if err != nil {
		t.Fatalf("Load() error: %v", err)
	}
	if cfg.Postgres.SlotStatsIntervalSeconds != 15 {
		t.Errorf("postgres.slot_stats_interval_seconds default = %d, want 15", cfg.Postgres.SlotStatsIntervalSeconds)
	}
}

func TestSlotStatsIntervalFromEnv(t *testing.T) {
	dir := t.TempDir()
	cfgFile := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(cfgFile, []byte("postgres:\n  enabled: true\n"), 0644); err != nil {
		t.Fatal(err)
	}
	t.Setenv("WATCHER_POSTGRES_SLOT_STATS_INTERVAL_SECONDS", "5")
	cfg, err := Load(cfgFile)
	if err != nil {
		t.Fatalf("Load() error: %v", err)
	}
	if cfg.Postgres.SlotStatsIntervalSeconds != 5 {
		t.Errorf("postgres.slot_stats_interval_seconds from env = %d, want 5", cfg.Postgres.SlotStatsIntervalSeconds)
	}
}

func TestSlotCleanupDefaults(t *testing.T) {
	dir := t.TempDir()
	cfgFile := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(cfgFile, []byte("postgres:\n  enabled: true\n"), 0644); err != nil {
		t.Fatal(err)
	}
	cfg, err := Load(cfgFile)
	if err != nil {
		t.Fatalf("Load() error: %v", err)
	}
	sc := cfg.Postgres.SlotCleanup
	if !sc.Enabled {
		t.Error("slot_cleanup.enabled default = false, want true")
	}
	if sc.IntervalMinutes != 10 {
		t.Errorf("slot_cleanup.interval_minutes = %d, want 10", sc.IntervalMinutes)
	}
	if sc.StaleAfterMinutes != 30 {
		t.Errorf("slot_cleanup.stale_after_minutes = %d, want 30", sc.StaleAfterMinutes)
	}
	if sc.RetainedWALThresholdBytes != 0 {
		t.Errorf("slot_cleanup.retained_wal_threshold_bytes = %d, want 0", sc.RetainedWALThresholdBytes)
	}
	if sc.DryRun {
		t.Error("slot_cleanup.dry_run default = true, want false")
	}
	if sc.SlotPattern != "^cdc_" {
		t.Errorf("slot_cleanup.slot_pattern = %q, want ^cdc_", sc.SlotPattern)
	}
	if sc.HeartbeatSeconds != 30 {
		t.Errorf("slot_cleanup.heartbeat_seconds = %d, want 30", sc.HeartbeatSeconds)
	}
	if cfg.Postgres.OwnerID == "" {
		t.Error("postgres.owner_id must default to the hostname")
	}
}

func TestSlotCleanupDryRunFromEnv(t *testing.T) {
	dir := t.TempDir()
	cfgFile := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(cfgFile, []byte("postgres:\n  enabled: true\n"), 0644); err != nil {
		t.Fatal(err)
	}
	t.Setenv("WATCHER_POSTGRES_SLOT_CLEANUP_DRY_RUN", "true")
	t.Setenv("WATCHER_POSTGRES_OWNER_ID", "pod-7")
	cfg, err := Load(cfgFile)
	if err != nil {
		t.Fatalf("Load() error: %v", err)
	}
	if !cfg.Postgres.SlotCleanup.DryRun {
		t.Error("WATCHER_POSTGRES_SLOT_CLEANUP_DRY_RUN=true not applied")
	}
	if cfg.Postgres.OwnerID != "pod-7" {
		t.Errorf("owner_id from env = %q, want pod-7", cfg.Postgres.OwnerID)
	}
}

// EXC-589: the CA that verifies the MySQL server comes from the environment
// like the credentials beside it.
func TestMySQLServerCAFromTheEnvironment(t *testing.T) {
	cfgFile := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(cfgFile, []byte("mysql:\n  enabled: true\n  host: db:3306\n"), 0644); err != nil {
		t.Fatal(err)
	}
	t.Setenv("WATCHER_MYSQL_CA_CERT", "-----BEGIN CERTIFICATE-----\nAA==\n-----END CERTIFICATE-----\n")
	cfg, err := Load(cfgFile)
	if err != nil {
		t.Fatalf("Load() error: %v", err)
	}
	if cfg.MySQL.CACert != os.Getenv("WATCHER_MYSQL_CA_CERT") {
		t.Errorf("mysql.ca_cert = %q", cfg.MySQL.CACert)
	}
}

func TestLoadRejectsBadSubjectPrefix(t *testing.T) {
	for name, prefix := range map[string]string{
		"trailing dot":  "cdc.",
		"leading dot":   ".cdc",
		"empty token":   "cdc..bad",
		"space":         "cdc bad",
		"tab":           "cdc\tbad",
		"control char":  "cdc\x00",
		"star wildcard": "cdc.*",
		"gt wildcard":   "cdc.>",
	} {
		t.Run(name, func(t *testing.T) {
			cfgFile := filepath.Join(t.TempDir(), "config.yaml")
			body := "nats:\n  subject_prefix: " + strconvQuote(prefix) + "\n"
			if err := os.WriteFile(cfgFile, []byte(body), 0o600); err != nil {
				t.Fatal(err)
			}
			if _, err := Load(cfgFile); err == nil {
				t.Fatalf("Load accepted subject_prefix %q", prefix)
			}
		})
	}
}

func TestLoadAcceptsDottedSubjectPrefix(t *testing.T) {
	cfgFile := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(cfgFile, []byte("nats:\n  subject_prefix: excalibase.cdc\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := Load(cfgFile)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.NATS.SubjectPrefix != "excalibase.cdc" {
		t.Errorf("prefix = %q", cfg.NATS.SubjectPrefix)
	}
}

func strconvQuote(s string) string { return strconv.Quote(s) }

func loadMySQLYAML(t *testing.T, body string) (*Config, error) {
	t.Helper()
	cfgFile := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(cfgFile, []byte("mysql:\n"+body), 0o600); err != nil {
		t.Fatal(err)
	}
	return Load(cfgFile)
}

func TestMySQLOffsetBucketDefaultsAndRejectsBadNames(t *testing.T) {
	cfg, err := loadMySQLYAML(t, "  enabled: true\n")
	if err != nil {
		t.Fatal(err)
	}
	if cfg.MySQL.OffsetBucket != "WATCHER_MYSQL_OFFSETS" || cfg.MySQL.ResetOffset != "" || cfg.MySQL.OffsetReplicas != 3 {
		t.Errorf("defaults: bucket %q reset %q replicas %d", cfg.MySQL.OffsetBucket, cfg.MySQL.ResetOffset, cfg.MySQL.OffsetReplicas)
	}
	if _, err := loadMySQLYAML(t, "  enabled: true\n  offset_bucket: \"bad name!\"\n"); err == nil {
		t.Fatal("Load accepted a bucket name JetStream refuses")
	}
}

func TestMySQLResetOffsetFromTheEnvironment(t *testing.T) {
	t.Setenv("WATCHER_MYSQL_RESET_OFFSET", "2026-11-26-purged")
	cfg, err := loadMySQLYAML(t, "  enabled: true\n")
	if err != nil {
		t.Fatal(err)
	}
	if cfg.MySQL.ResetOffset != "2026-11-26-purged" {
		t.Error("reset_offset not read from WATCHER_MYSQL_RESET_OFFSET")
	}
}

// A watcher with MySQL off must not be stopped by a MySQL setting.
func TestMySQLOffsetSettingsAreOnlyCheckedWhenMySQLIsOn(t *testing.T) {
	if _, err := loadMySQLYAML(t, "  enabled: false\n  offset_bucket: \"bad name!\"\n"); err != nil {
		t.Fatalf("a disabled MySQL's bucket was validated: %v", err)
	}
	if _, err := loadMySQLYAML(t, "  enabled: true\n  offset_bucket: \"bad name!\"\n"); err == nil {
		t.Fatal("an enabled MySQL accepted a bad bucket name")
	}
	for _, replicas := range []string{"0", "6", "-1"} {
		if _, err := loadMySQLYAML(t, "  enabled: true\n  offset_replicas: "+replicas+"\n"); err == nil {
			t.Errorf("offset_replicas %s accepted", replicas)
		}
	}
}

func loadPostgresYAML(t *testing.T, body string) (*Config, error) {
	t.Helper()
	cfgFile := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(cfgFile, []byte("postgres:\n"+body), 0o600); err != nil {
		t.Fatal(err)
	}
	return Load(cfgFile)
}

func TestPostgresModeDefaultsToPlainAndAcceptsDocumentdb(t *testing.T) {
	plain, err := loadPostgresYAML(t, "  enabled: true\n")
	if err != nil || plain.Postgres.Mode != "" {
		t.Fatalf("default mode %q, err %v", plain.Postgres.Mode, err)
	}
	if plain.Postgres.NamesBucket != "WATCHER_PG_NAMES" || plain.Postgres.NamesReplicas != 3 {
		t.Errorf("names bucket %q replicas %d", plain.Postgres.NamesBucket, plain.Postgres.NamesReplicas)
	}
	documents, err := loadPostgresYAML(t, documentYAML)
	if err != nil || documents.Postgres.Mode != "documentdb" {
		t.Fatalf("mode %q, err %v", documents.Postgres.Mode, err)
	}
}

func TestPostgresModeRefusesAnythingElse(t *testing.T) {
	if _, err := loadPostgresYAML(t, "  enabled: true\n  mode: mongo\n"); err == nil {
		t.Fatal("an unknown mode was accepted")
	}
}

func TestDocumentNamesSettingsAreCheckedOnlyInDocumentMode(t *testing.T) {
	if _, err := loadPostgresYAML(t, "  enabled: true\n  names_bucket: \"bad name!\"\n"); err != nil {
		t.Fatalf("a plain Postgres watcher was stopped by a document setting: %v", err)
	}
	if _, err := loadPostgresYAML(t, documentYAML+"  names_bucket: \"bad name!\"\n"); err == nil {
		t.Fatal("a bad bucket name was accepted")
	}
	if _, err := loadPostgresYAML(t, documentYAML+"  names_replicas: 6\n"); err == nil {
		t.Fatal("names_replicas 6 was accepted")
	}
}

const documentYAML = "  enabled: true\n  mode: documentdb\n  create_publication: false\n"

// Document mode reads the provisioned publication and nothing else.
func TestDocumentModeRefusesSettingsThatWouldReadOtherTables(t *testing.T) {
	for _, extra := range []string{"  create_publication: true\n", "  capture_ddl: true\n", "  snapshot_mode: chunked\n"} {
		body := "  enabled: true\n  mode: documentdb\n  create_publication: false\n" + extra
		if _, err := loadPostgresYAML(t, body); err == nil {
			t.Errorf("accepted %q", extra)
		}
	}
	if _, err := loadPostgresYAML(t, "  enabled: true\n  mode: documentdb\n"); err == nil {
		t.Error("accepted the default create_publication, which would publish every table")
	}
}
