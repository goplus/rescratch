// Package config reads and validates the YAML configuration for each service.
package config

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	executorapi "github.com/goplus/rescratch/api/executor"
	"gopkg.in/yaml.v3"
)

type Server struct {
	Listen string `yaml:"listen"`
}

type WebServer struct {
	Listen        string `yaml:"listen"`
	ContentListen string `yaml:"content_listen"`
}

// Database contains PostgreSQL connection and pool settings. PasswordEnv names
// the environment variable holding the password; the password is never stored
// in YAML.
type Database struct {
	Host            string        `yaml:"host"`
	Port            int           `yaml:"port"`
	Name            string        `yaml:"name"`
	User            string        `yaml:"user"`
	PasswordEnv     string        `yaml:"password_env"`
	SSLMode         string        `yaml:"ssl_mode"`
	SSLRootCert     string        `yaml:"ssl_root_cert"`
	ConnectTimeout  time.Duration `yaml:"connect_timeout"`
	MaxOpenConns    int           `yaml:"max_open_conns"`
	MaxIdleConns    int           `yaml:"max_idle_conns"`
	ConnMaxLifetime time.Duration `yaml:"conn_max_lifetime"`
	ConnMaxIdleTime time.Duration `yaml:"conn_max_idle_time"`
}

type ArchiveAuth struct {
	PublisherTokenEnv string `yaml:"publisher_token_env"`
	ReaderTokenEnv    string `yaml:"reader_token_env"`
	ImporterTokenEnv  string `yaml:"importer_token_env"`
}

type LocalStorage struct {
	Dir string `yaml:"dir"`
}

type KodoStorage struct {
	VerifyWorkers int    `yaml:"verify_workers"`
	HashDomain    string `yaml:"hash_domain"`
	Bucket        string `yaml:"bucket"`
	Region        string `yaml:"region"`
	Prefix        string `yaml:"prefix"`
	AccessKeyEnv  string `yaml:"access_key_env"`
	SecretKeyEnv  string `yaml:"secret_key_env"`
}

type Storage struct {
	Driver string       `yaml:"driver"`
	Local  LocalStorage `yaml:"local"`
	Kodo   KodoStorage  `yaml:"kodo"`
}

type ArchiveConfig struct {
	Server       Server      `yaml:"server"`
	Database     Database    `yaml:"database"`
	Auth         ArchiveAuth `yaml:"auth"`
	Repositories []string    `yaml:"repositories"`
	Storage      Storage     `yaml:"storage"`
}

type ArchiveClient struct {
	URL            string `yaml:"url"`
	ReaderTokenEnv string `yaml:"reader_token_env"`
}

type ExecutorClient struct {
	URL            string `yaml:"url"`
	ReaderTokenEnv string `yaml:"reader_token_env"`
}

type Admin struct {
	TokenEnv string `yaml:"token_env"`
}

type Fixture struct {
	Path string `yaml:"path"`
}

type WebConfig struct {
	Server   WebServer      `yaml:"server"`
	Database Database       `yaml:"database"`
	Archive  ArchiveClient  `yaml:"archive"`
	Executor ExecutorClient `yaml:"executor"`
	Admin    Admin          `yaml:"admin"`
	Fixture  Fixture        `yaml:"fixture"`
}

type ExecutorArchive struct {
	URL               string `yaml:"url"`
	PublisherTokenEnv string `yaml:"publisher_token_env"`
}

type ExecutorAuth struct {
	ScheduleTokenEnv string `yaml:"schedule_token_env"`
	ReaderTokenEnv   string `yaml:"reader_token_env"`
}

type Scratch struct {
	FixtureURL string `yaml:"fixture_url"`
}

type Collection struct {
	DirectUploadMinBytes int64         `yaml:"direct_upload_min_bytes"`
	Workers              int           `yaml:"workers"`
	MetadataWorkers      int           `yaml:"metadata_workers"`
	AssetWorkers         int           `yaml:"asset_workers"`
	AssetCheckWorkers    int           `yaml:"asset_check_workers"`
	AssetUploadWorkers   int           `yaml:"asset_upload_workers"`
	AssetBufferBytes     int64         `yaml:"asset_buffer_bytes"`
	RequestsPerSecond    float64       `yaml:"requests_per_second"`
	ProjectTimeBudget    time.Duration `yaml:"project_time_budget"`
}

// ExecutorNode 是 Executor 启动必填项。带宽为本机可用上限，使用量由系统计数器采样。
type ExecutorNode struct {
	ID            string `yaml:"id"`               // 持久节点编号，进程重启后保持不变
	RxBytesPerSec int64  `yaml:"rx_bytes_per_sec"` // 入站字节/秒
	TxBytesPerSec int64  `yaml:"tx_bytes_per_sec"` // 出站字节/秒
}

type ExecutorConfig struct {
	Executor   *ExecutorNode   `yaml:"executor,omitempty"`
	Server     Server          `yaml:"server"`
	Database   Database        `yaml:"database"`
	Archive    ExecutorArchive `yaml:"archive"`
	Auth       ExecutorAuth    `yaml:"auth"`
	Scratch    Scratch         `yaml:"scratch"`
	Collection Collection      `yaml:"collection"`
}

func defaultDatabase(user, passwordEnv string) Database {
	return Database{
		Host:            "localhost",
		Port:            5432,
		Name:            "rescratch",
		User:            user,
		PasswordEnv:     passwordEnv,
		SSLMode:         "disable",
		ConnectTimeout:  5 * time.Second,
		MaxOpenConns:    10,
		MaxIdleConns:    5,
		ConnMaxLifetime: 30 * time.Minute,
		ConnMaxIdleTime: 5 * time.Minute,
	}
}

func DefaultArchive() ArchiveConfig {
	return ArchiveConfig{
		Server:   Server{Listen: "127.0.0.1:8092"},
		Database: defaultDatabase("rescratch_git", "RESCRATCH_ARCHIVE_DATABASE_PASSWORD"),
		Auth: ArchiveAuth{
			PublisherTokenEnv: "RESCRATCH_STORAGE_TOKEN",
			ReaderTokenEnv:    "RESCRATCH_READ_TOKEN",
			ImporterTokenEnv:  "RESCRATCH_IMPORT_TOKEN",
		},
		Repositories: []string{},
		Storage: Storage{
			Driver: "local",
			Local:  LocalStorage{Dir: "data/objects"},
			Kodo: KodoStorage{
				AccessKeyEnv: "QINIU_ACCESS_KEY",
				SecretKeyEnv: "QINIU_SECRET_KEY",
			},
		},
	}
}

func DefaultWeb() WebConfig {
	return WebConfig{
		Server:   WebServer{Listen: "127.0.0.1:8080"},
		Database: defaultDatabase("rescratch_web", "RESCRATCH_WEB_DATABASE_PASSWORD"),
		Archive:  ArchiveClient{URL: "http://127.0.0.1:8092", ReaderTokenEnv: "RESCRATCH_READ_TOKEN"},
		Executor: ExecutorClient{URL: "http://127.0.0.1:8091", ReaderTokenEnv: "RESCRATCH_EXECUTOR_READ_TOKEN"},
		Admin:    Admin{TokenEnv: "RESCRATCH_ADMIN_TOKEN"},
	}
}

func DefaultExecutor() ExecutorConfig {
	database := defaultDatabase("rescratch_sync", "RESCRATCH_EXECUTOR_DATABASE_PASSWORD")
	database.MaxOpenConns = 20
	return ExecutorConfig{
		Server:   Server{Listen: "127.0.0.1:8091"},
		Database: database,
		Archive:  ExecutorArchive{URL: "https://localhost:8443", PublisherTokenEnv: "RESCRATCH_STORAGE_TOKEN"},
		Auth:     ExecutorAuth{ScheduleTokenEnv: "RESCRATCH_EXECUTOR_CORE_TOKEN", ReaderTokenEnv: "RESCRATCH_EXECUTOR_READ_TOKEN"},
		Collection: Collection{
			Workers:           2,
			MetadataWorkers:   2,
			AssetWorkers:      8,
			RequestsPerSecond: 1,
		},
	}
}

func LoadArchive(path string) (ArchiveConfig, error) {
	cfg := DefaultArchive()
	if err := decode(path, &cfg); err != nil {
		return ArchiveConfig{}, err
	}
	resolveDatabasePaths(path, &cfg.Database)
	if cfg.Storage.Driver == "local" {
		cfg.Storage.Local.Dir = resolvePath(path, cfg.Storage.Local.Dir)
	}
	if err := cfg.Validate(); err != nil {
		return ArchiveConfig{}, err
	}
	return cfg, nil
}

func LoadWeb(path string) (WebConfig, error) {
	cfg := DefaultWeb()
	if err := decode(path, &cfg); err != nil {
		return WebConfig{}, err
	}
	resolveDatabasePaths(path, &cfg.Database)
	if cfg.Fixture.Path != "" {
		cfg.Fixture.Path = resolvePath(path, cfg.Fixture.Path)
	}
	if err := cfg.Validate(); err != nil {
		return WebConfig{}, err
	}
	return cfg, nil
}

func LoadExecutor(path string) (ExecutorConfig, error) {
	return loadExecutor(path, DefaultExecutor())
}

func loadExecutor(path string, cfg ExecutorConfig) (ExecutorConfig, error) {
	if err := decode(path, &cfg); err != nil {
		return ExecutorConfig{}, err
	}
	resolveDatabasePaths(path, &cfg.Database)
	if err := cfg.Validate(); err != nil {
		return ExecutorConfig{}, err
	}
	return cfg, nil
}

func resolveDatabasePaths(configPath string, database *Database) {
	database.SSLRootCert = resolvePath(configPath, database.SSLRootCert)
}

func resolvePath(configPath, value string) string {
	if value == "" || filepath.IsAbs(value) {
		return value
	}
	abs, err := filepath.Abs(configPath)
	if err != nil {
		return filepath.Clean(filepath.Join(filepath.Dir(configPath), value))
	}
	return filepath.Clean(filepath.Join(filepath.Dir(abs), value))
}

func decode(path string, target any) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("read configuration: %w", err)
	}
	var document yaml.Node
	nodes := yaml.NewDecoder(bytes.NewReader(data))
	if err = nodes.Decode(&document); err != nil {
		if errors.Is(err, io.EOF) {
			return errors.New("configuration must not be empty")
		}
		return safeDecodeError(err)
	}
	if len(document.Content) != 1 || document.Content[0].Kind != yaml.MappingNode {
		return errors.New("configuration must be a mapping")
	}
	_, schedulerConfig := target.(*schedulerDocument)
	if err = validateNodes(document.Content[0], nil, schedulerConfig); err != nil {
		return err
	}
	var extra yaml.Node
	if err = nodes.Decode(&extra); !errors.Is(err, io.EOF) {
		return errors.New("configuration must contain exactly one YAML document")
	}
	decoder := yaml.NewDecoder(bytes.NewReader(data))
	decoder.KnownFields(true)
	if err = decoder.Decode(target); err != nil {
		return safeDecodeError(err)
	}
	return nil
}

func safeDecodeError(err error) error {
	var typeError *yaml.TypeError
	if errors.As(err, &typeError) {
		for _, issue := range typeError.Errors {
			line, detail, ok := strings.Cut(issue, ": ")
			if !ok || !strings.HasPrefix(line, "line ") {
				continue
			}
			if field, _, found := strings.Cut(strings.TrimPrefix(detail, "field "), " not found in type "); strings.HasPrefix(detail, "field ") && found {
				return fmt.Errorf("decode configuration: %s: unknown field %s", line, field)
			}
			if strings.HasPrefix(detail, "mapping key ") && strings.Contains(detail, " already defined at line ") {
				return fmt.Errorf("decode configuration: %s: duplicate mapping key", line)
			}
		}
	}
	return errors.New("decode configuration: invalid YAML or field type")
}

func validateNodes(node *yaml.Node, path []string, schedulerConfig bool) error {
	if node.ShortTag() == "!!null" {
		return fmt.Errorf("%s must not be null", strings.Join(path, "."))
	}
	if schedulerConfig || len(path) > 0 && path[0] == "discovery" {
		if node.Kind == yaml.AliasNode {
			if schedulerConfig {
				return errors.New("scheduler configuration does not support YAML aliases")
			}
			return errors.New("discovery configuration does not support YAML aliases")
		}
		if node.Kind == yaml.SequenceNode {
			for i, child := range node.Content {
				if err := validateNodes(child, append(path, strconv.Itoa(i)), schedulerConfig); err != nil {
					return err
				}
			}
		}
		if schedulerConfig && schedulerInteger(path) && node.ShortTag() != "!!int" {
			return fmt.Errorf("%s must be an integer", strings.Join(path, "."))
		}
	}
	if node.Kind != yaml.MappingNode {
		return nil
	}
	integer := map[string]bool{
		"database.port": true, "database.max_open_conns": true, "database.max_idle_conns": true,
		"collection.workers": true, "collection.metadata_workers": true,
		"executor.rx_bytes_per_sec": true, "executor.tx_bytes_per_sec": true,
		"collection.asset_workers": true, "collection.asset_check_workers": true, "collection.asset_upload_workers": true,
		"collection.asset_buffer_bytes": true, "collection.direct_upload_min_bytes": true, "storage.kodo.verify_workers": true,
		"discovery.start_id": true, "discovery.end_id": true, "discovery.batch_size": true,
	}
	for i := 0; i < len(node.Content); i += 2 {
		key, value := node.Content[i], node.Content[i+1]
		if schedulerConfig && (key.Kind != yaml.ScalarNode || key.Value == "<<") {
			return errors.New("scheduler configuration requires scalar keys without YAML merges")
		}
		fieldPath := append(append([]string{}, path...), key.Value)
		name := strings.Join(fieldPath, ".")
		if (integer[name] || strings.HasPrefix(name, "discovery.batches.")) && value.ShortTag() != "!!int" {
			return fmt.Errorf("%s must be an integer", name)
		}
		if err := validateNodes(value, fieldPath, schedulerConfig); err != nil {
			return err
		}
	}
	return nil
}

func (d Database) Validate() error {
	for _, field := range []struct{ name, value string }{
		{"host", d.Host}, {"name", d.Name}, {"user", d.User}, {"password_env", d.PasswordEnv},
	} {
		if strings.TrimSpace(field.value) == "" {
			return fmt.Errorf("database.%s must not be empty", field.name)
		}
	}
	if d.Port < 1 || d.Port > 65535 {
		return errors.New("database.port must be between 1 and 65535")
	}
	switch d.SSLMode {
	case "disable", "allow", "prefer", "require":
	case "verify-ca", "verify-full":
		if strings.TrimSpace(d.SSLRootCert) == "" {
			return errors.New("database.ssl_root_cert is required for certificate verification")
		}
	default:
		return errors.New("database.ssl_mode is invalid")
	}
	if d.ConnectTimeout <= 0 {
		return errors.New("database.connect_timeout must be positive")
	}
	if d.MaxOpenConns <= 0 {
		return errors.New("database.max_open_conns must be positive")
	}
	if d.MaxIdleConns < 0 || d.MaxIdleConns > d.MaxOpenConns {
		return errors.New("database.max_idle_conns must be between zero and max_open_conns")
	}
	if d.ConnMaxLifetime < 0 || d.ConnMaxIdleTime < 0 {
		return errors.New("database connection lifetime and idle time must not be negative")
	}
	return nil
}

// Password resolves the password without exposing it through configuration errors.
func (d Database) Password() (string, error) {
	value, ok := os.LookupEnv(d.PasswordEnv)
	if !ok {
		return "", errors.New("database password environment variable is not set")
	}
	return value, nil
}

func validateListen(name, address string, loopback bool) error {
	host, port, err := net.SplitHostPort(address)
	if err != nil || !validListenPort(port) {
		return fmt.Errorf("%s must be an address with a valid port", name)
	}
	if loopback && host != "localhost" && !net.ParseIP(host).IsLoopback() {
		return fmt.Errorf("%s must be a loopback address", name)
	}
	return nil
}

func validListenPort(port string) bool {
	// Port zero requests an ephemeral listener and is used by local/test deployments.
	_, err := strconv.ParseUint(port, 10, 16)
	return err == nil
}

func validPort(port string) bool {
	value, err := strconv.ParseUint(port, 10, 16)
	return err == nil && value != 0
}

func listenersOverlap(a, b string) bool {
	ah, ap, _ := net.SplitHostPort(a)
	bh, bp, _ := net.SplitHostPort(b)
	aPort, _ := strconv.ParseUint(ap, 10, 16)
	bPort, _ := strconv.ParseUint(bp, 10, 16)
	if aPort == 0 || bPort == 0 || aPort != bPort {
		return false
	}
	ai, bi := net.ParseIP(ah), net.ParseIP(bh)
	if ah == "" || bh == "" || ai.IsUnspecified() || bi.IsUnspecified() {
		return true
	}
	return strings.EqualFold(ah, bh) || (ai != nil && ai.Equal(bi)) ||
		(strings.EqualFold(ah, "localhost") && bi.IsLoopback()) ||
		(strings.EqualFold(bh, "localhost") && ai.IsLoopback())
}

func listenOverlapsEndpoint(address, target, port string) bool {
	host, listenPort, _ := net.SplitHostPort(address)
	listenPortNumber, _ := strconv.ParseUint(listenPort, 10, 16)
	targetPortNumber, _ := strconv.ParseUint(port, 10, 16)
	if listenPortNumber == 0 || listenPortNumber != targetPortNumber {
		return false
	}
	local := func(value string) bool {
		return strings.EqualFold(value, "localhost") || net.ParseIP(value).IsLoopback()
	}
	return strings.EqualFold(host, target) ||
		(local(target) && (local(host) || host == "" || net.ParseIP(host).IsUnspecified()))
}

type namedValue struct {
	name  string
	value string
}

func requireEnvNames(fields ...namedValue) error {
	for _, field := range fields {
		if strings.TrimSpace(field.value) == "" {
			return fmt.Errorf("%s must not be empty", field.name)
		}
	}
	return nil
}

func (cfg ArchiveConfig) Validate() error {
	if err := cfg.Database.Validate(); err != nil {
		return err
	}
	if err := validateListen("server.listen", cfg.Server.Listen, true); err != nil {
		return err
	}
	if err := requireEnvNames(
		namedValue{"auth.publisher_token_env", cfg.Auth.PublisherTokenEnv},
		namedValue{"auth.reader_token_env", cfg.Auth.ReaderTokenEnv},
		namedValue{"auth.importer_token_env", cfg.Auth.ImporterTokenEnv},
	); err != nil {
		return err
	}
	switch cfg.Storage.Driver {
	case "local":
		if strings.TrimSpace(cfg.Storage.Local.Dir) == "" {
			return errors.New("storage.local.dir is required for local storage")
		}
	case "kodo":
		if cfg.Storage.Kodo.VerifyWorkers < 0 {
			return errors.New("storage.kodo.verify_workers must be non-negative")
		}
		if strings.TrimSpace(cfg.Storage.Kodo.Bucket) == "" || strings.TrimSpace(cfg.Storage.Kodo.Region) == "" {
			return errors.New("storage.kodo.bucket and region are required for Kodo")
		}
		if err := requireEnvNames(
			namedValue{"storage.kodo.access_key_env", cfg.Storage.Kodo.AccessKeyEnv},
			namedValue{"storage.kodo.secret_key_env", cfg.Storage.Kodo.SecretKeyEnv},
		); err != nil {
			return err
		}
	default:
		return errors.New("storage.driver must be local or kodo")
	}
	return nil
}

func (cfg WebConfig) Validate() error {
	if err := cfg.Database.Validate(); err != nil {
		return err
	}
	if err := validateListen("server.listen", cfg.Server.Listen, false); err != nil {
		return err
	}
	if cfg.Server.ContentListen != "" {
		if err := validateListen("server.content_listen", cfg.Server.ContentListen, false); err != nil {
			return err
		}
		if listenersOverlap(cfg.Server.Listen, cfg.Server.ContentListen) {
			return errors.New("server.content_listen overlaps server.listen")
		}
	}
	archiveURL, err := executorapi.ServiceURL(cfg.Archive.URL)
	if err != nil || archiveURL.ForceQuery {
		return errors.New("archive.url requires an absolute HTTP or HTTPS URL")
	}
	archivePort := archiveURL.Port()
	if archivePort == "" {
		archivePort = "443"
		if archiveURL.Scheme == "http" {
			archivePort = "80"
		}
	}
	if !validPort(archivePort) {
		return errors.New("invalid archive.url port")
	}
	target := archiveURL.Hostname()
	if listenOverlapsEndpoint(cfg.Server.Listen, target, archivePort) {
		return errors.New("archive.url and server.listen must differ")
	}
	if cfg.Server.ContentListen != "" && listenOverlapsEndpoint(cfg.Server.ContentListen, target, archivePort) {
		return errors.New("archive.url and server.content_listen must differ")
	}
	if cfg.Executor.URL != "" {
		if _, err := executorapi.ServiceURL(cfg.Executor.URL); err != nil {
			return errors.New("invalid executor.url")
		}
	}
	return requireEnvNames(
		namedValue{"archive.reader_token_env", cfg.Archive.ReaderTokenEnv},
		namedValue{"executor.reader_token_env", cfg.Executor.ReaderTokenEnv},
		namedValue{"admin.token_env", cfg.Admin.TokenEnv},
	)
}

func (cfg ExecutorConfig) Validate() error {
	if node := cfg.Executor; node != nil && (strings.TrimSpace(node.ID) == "" || strings.ContainsAny(node.ID, " \t\n\r/") || len(node.ID) > 128 || node.RxBytesPerSec <= 0 || node.TxBytesPerSec <= 0) {
		return errors.New("executor requires a stable id and positive rx_bytes_per_sec and tx_bytes_per_sec")
	}
	if err := cfg.Database.Validate(); err != nil {
		return err
	}
	if err := validateListen("server.listen", cfg.Server.Listen, true); err != nil {
		return err
	}
	if _, err := executorapi.ServiceURL(cfg.Archive.URL); err != nil {
		return errors.New("archive.url must be the private archive HTTP or HTTPS URL")
	}
	if fixture := cfg.Scratch.FixtureURL; fixture != "" {
		u, err := executorapi.ServiceURL(fixture)
		if err != nil || u.Scheme != "https" || (u.Hostname() != "localhost" && !net.ParseIP(u.Hostname()).IsLoopback()) {
			return errors.New("scratch.fixture_url must be a loopback HTTPS origin")
		}
	}
	if err := requireEnvNames(
		namedValue{"archive.publisher_token_env", cfg.Archive.PublisherTokenEnv},
		namedValue{"auth.schedule_token_env", cfg.Auth.ScheduleTokenEnv},
		namedValue{"auth.reader_token_env", cfg.Auth.ReaderTokenEnv},
	); err != nil {
		return err
	}
	c := cfg.Collection
	if c.Workers > math.MaxInt32 {
		return errors.New("collection.workers must be a positive 32-bit integer for scheduler registration")
	}
	minimumOpenConnections := 8
	for _, field := range []struct {
		name  string
		count int
	}{
		{"workers", c.Workers},
		{"metadata_workers", c.MetadataWorkers},
		{"asset_workers", c.AssetWorkers},
	} {
		if field.count < 1 {
			return fmt.Errorf("collection.%s must be positive", field.name)
		}
		if field.count > math.MaxInt-minimumOpenConnections {
			return errors.New("required database.max_open_conns exceeds integer range")
		}
		minimumOpenConnections += field.count
	}
	if c.AssetCheckWorkers < 0 || c.AssetCheckWorkers > c.AssetWorkers {
		return errors.New("collection.asset_check_workers must be between 0 and asset_workers")
	}
	if c.AssetUploadWorkers < 0 || c.AssetUploadWorkers > c.AssetWorkers {
		return errors.New("collection.asset_upload_workers must be between 0 and asset_workers")
	}
	if c.DirectUploadMinBytes < 0 || c.DirectUploadMinBytes > 64<<20 {
		return errors.New("collection.direct_upload_min_bytes must be between 0 and 67108864")
	}
	if c.AssetBufferBytes != 0 && c.AssetBufferBytes < 64<<20 {
		return errors.New("collection.asset_buffer_bytes must be zero or at least 67108864")
	}
	if cfg.Database.MaxOpenConns < minimumOpenConnections {
		return fmt.Errorf("database.max_open_conns must be at least %d for the configured collection workers", minimumOpenConnections)
	}
	if c.RequestsPerSecond <= 0 || math.IsInf(c.RequestsPerSecond, 0) || math.IsNaN(c.RequestsPerSecond) {
		return errors.New("collection.requests_per_second must be finite and positive")
	}
	if c.ProjectTimeBudget < 0 {
		return errors.New("collection.project_time_budget must not be negative")
	}
	return nil
}
