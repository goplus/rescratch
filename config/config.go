// Package config 读取 rescratch YAML 配置并校验参数，不建立数据库连接。
package config

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	syncapi "github.com/goplus/rescratch/api/sync"
	"gopkg.in/yaml.v3"
)

// Archive configures the private listener and its credential environment variables.
type Archive struct {
	Listen            string   `yaml:"listen"`
	PublisherTokenEnv string   `yaml:"publisher_token_env"`
	ReaderTokenEnv    string   `yaml:"reader_token_env"`
	ImporterTokenEnv  string   `yaml:"importer_token_env"`
	Repositories      []string `yaml:"repositories"`
}

type Web struct {
	ContentListen string `yaml:"content_listen"`
	ArchiveURL    string `yaml:"archive_url"`
	Listen        string `yaml:"listen"`
	AdminTokenEnv string `yaml:"admin_token_env"`
	SyncURL       string `yaml:"sync_url"`
	Fixture       string `yaml:"fixture"`
}

type Blob struct {
	Driver string `yaml:"driver"`
	Dir    string `yaml:"dir"`
	Bucket string `yaml:"bucket"`
	Region string `yaml:"region"`
	Prefix string `yaml:"prefix"`
}

type Config struct {
	Archive  Archive  `yaml:"archive"`
	Web      Web      `yaml:"web"`
	Blob     Blob     `yaml:"blob"`
	Database Database `yaml:"database"` // PostgreSQL 连接及连接池参数。
}

// Database 保存连接参数。密码只通过 PasswordEnv 指定的环境变量获取。
type Database struct {
	Host            string        `yaml:"host"`               // 主机名或 IP。
	Port            int           `yaml:"port"`               // PostgreSQL 端口。
	Name            string        `yaml:"name"`               // 数据库名称。
	User            string        `yaml:"user"`               // 数据库用户名。
	PasswordEnv     string        `yaml:"password_env"`       // 密码环境变量名称，不保存密码本身。
	SSLMode         string        `yaml:"ssl_mode"`           // PostgreSQL TLS 模式。
	SSLRootCert     string        `yaml:"ssl_root_cert"`      // CA 根证书路径。
	ConnectTimeout  time.Duration `yaml:"connect_timeout"`    // 建立连接的超时时间。
	MaxOpenConns    int           `yaml:"max_open_conns"`     // 单进程最大打开连接数。
	MaxIdleConns    int           `yaml:"max_idle_conns"`     // 单进程最大空闲连接数。
	ConnMaxLifetime time.Duration `yaml:"conn_max_lifetime"`  // 连接最长复用时间，0 表示不限制。
	ConnMaxIdleTime time.Duration `yaml:"conn_max_idle_time"` // 连接最长空闲时间，0 表示不限制。
}

// Default 返回与 YAML 示例一致的本地开发默认值。
func Default() Config {
	return Config{
		Archive: Archive{Listen: "127.0.0.1:8092", PublisherTokenEnv: "RESCRATCH_STORAGE_TOKEN", ReaderTokenEnv: "RESCRATCH_READ_TOKEN", ImporterTokenEnv: "RESCRATCH_IMPORT_TOKEN", Repositories: []string{}},
		Web:     Web{ArchiveURL: "http://127.0.0.1:8092", Listen: "127.0.0.1:8080", AdminTokenEnv: "RESCRATCH_ADMIN_TOKEN", SyncURL: "http://127.0.0.1:8091"},
		Blob:    Blob{Driver: "local", Dir: "/var/lib/rescratch/objects"},
		Database: Database{
			Host:            "localhost",
			Port:            5432,
			Name:            "rescratch",
			User:            "rescratch",
			PasswordEnv:     "RESCRATCH_DATABASE_PASSWORD",
			SSLMode:         "disable",
			ConnectTimeout:  5 * time.Second,
			MaxOpenConns:    10,
			MaxIdleConns:    5,
			ConnMaxLifetime: 30 * time.Minute,
			ConnMaxIdleTime: 5 * time.Minute,
		},
	}
}

// Load 加载一个 YAML 文档，以默认值填充省略字段并校验；不读取密码或连接数据库。
func Load(path string) (Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return Config{}, fmt.Errorf("read configuration: %w", err)
	}
	cfg := Default()
	// 省略的配置段沿用默认值，显式 null 的配置段无效。
	input := &struct {
		Archive  *Archive  `yaml:"archive"`
		Web      *Web      `yaml:"web"`
		Blob     *Blob     `yaml:"blob"`
		Database *Database `yaml:"database"`
	}{Database: &cfg.Database, Archive: &cfg.Archive, Web: &cfg.Web, Blob: &cfg.Blob}
	decoder := yaml.NewDecoder(bytes.NewReader(data))
	decoder.KnownFields(true)
	if err := decoder.Decode(&input); err != nil {
		// YAML 类型错误可能包含输入值，因此不回显解析器的原始错误。
		return Config{}, errors.New("decode configuration: invalid YAML or unknown field")
	}
	if input == nil || input.Database == nil {
		return Config{}, errors.New("database must be a mapping")
	}
	if input.Archive == nil || input.Web == nil || input.Blob == nil {
		return Config{}, errors.New("archive, web and blob must be mappings")
	}
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		return Config{}, errors.New("configuration must contain exactly one YAML document")
	}
	if err := validateScalars(data); err != nil {
		return Config{}, err
	}
	if err := cfg.Validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

// YAML 解码到带默认值的结构体时会忽略 null、将小数截为整数；按原始标签检查显式配置。
func validateScalars(data []byte) error {
	var sections map[string]map[string]yaml.Node
	if err := yaml.Unmarshal(data, &sections); err != nil {
		return errors.New("decode configuration: invalid mapping")
	}
	for _, section := range slices.Sorted(maps.Keys(sections)) {
		fields := sections[section]
		for _, key := range slices.Sorted(maps.Keys(fields)) {
			value := fields[key]
			if value.ShortTag() == "!!null" {
				return fmt.Errorf("%s.%s must not be null", section, key)
			}
			if section != "database" {
				continue
			}
			switch key {
			case "port", "max_open_conns", "max_idle_conns":
				if value.ShortTag() != "!!int" {
					return fmt.Errorf("database.%s must be an integer", key)
				}
			}
		}
	}
	return nil
}

// Validate 校验静态参数，不检查证书文件、密码或数据库是否实际可用。
func (d Database) Validate() error {
	for _, field := range []struct {
		name  string
		value string
	}{
		{name: "host", value: d.Host},
		{name: "name", value: d.Name},
		{name: "user", value: d.User},
		{name: "password_env", value: d.PasswordEnv},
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

// Password 按需读取密码。缺失环境变量返回错误；显式设置为空允许无密码测试。
// 返回值仅供数据库客户端使用，不得写入日志或错误消息。
func (d Database) Password() (string, error) {
	value, ok := os.LookupEnv(d.PasswordEnv)
	if !ok {
		return "", errors.New("database password environment variable is not set")
	}
	return value, nil
}

// listenersOverlap compares validated bind addresses without resolving DNS.
func listenersOverlap(a, b string) bool {
	ah, ap, _ := net.SplitHostPort(a)
	bh, bp, _ := net.SplitHostPort(b)
	port := strings.TrimLeft(ap, "0")
	if port == "" || port != strings.TrimLeft(bp, "0") {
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

func (cfg Config) Validate() error {
	if err := cfg.Database.Validate(); err != nil {
		return err
	}
	validPort := func(port string) bool {
		_, err := strconv.ParseUint(port, 10, 16)
		return err == nil
	}
	host, port, err := net.SplitHostPort(cfg.Archive.Listen)
	if err != nil || !validPort(port) || (host != "localhost" && !net.ParseIP(host).IsLoopback()) {
		return errors.New("archive.listen must be a loopback address with a port")
	}
	if _, port, err := net.SplitHostPort(cfg.Web.Listen); err != nil || !validPort(port) {
		return errors.New("invalid web.listen")
	}
	if listenersOverlap(cfg.Archive.Listen, cfg.Web.Listen) {
		return errors.New("archive.listen and web.listen must differ")
	}
	if addr := cfg.Web.ContentListen; addr != "" {
		_, port, err := net.SplitHostPort(addr)
		if err != nil {
			return fmt.Errorf("invalid web.content_listen %q: %w", addr, err)
		}
		if !validPort(port) || strings.TrimLeft(port, "0") == "" {
			return fmt.Errorf("invalid web.content_listen port in %q: expected 1 through 65535", addr)
		}
		if listenersOverlap(addr, cfg.Web.Listen) || listenersOverlap(addr, cfg.Archive.Listen) {
			return fmt.Errorf("web.content_listen %q overlaps web.listen or archive.listen", addr)
		}
	}
	archiveURL, err := syncapi.ServiceURL(cfg.Web.ArchiveURL)
	if err != nil || archiveURL.ForceQuery {
		return errors.New("web.archive_url requires an absolute HTTPS URL or loopback HTTP URL")
	}
	archivePort := archiveURL.Port()
	if archivePort == "" {
		archivePort = "443"
		if archiveURL.Scheme == "http" {
			archivePort = "80"
		}
	}
	if !validPort(archivePort) {
		return errors.New("invalid web.archive_url port")
	}
	webHost, webPort, _ := net.SplitHostPort(cfg.Web.Listen)
	target := archiveURL.Hostname()
	local := func(h string) bool { return strings.EqualFold(h, "localhost") || net.ParseIP(h).IsLoopback() }
	if webPort == archivePort && (strings.EqualFold(webHost, target) || (local(target) && (local(webHost) || webHost == "" || net.ParseIP(webHost).IsUnspecified()))) {
		return errors.New("web.archive_url and web.listen must differ")
	}
	if cfg.Web.SyncURL != "" {
		if _, err := syncapi.ServiceURL(cfg.Web.SyncURL); err != nil {
			return errors.New("invalid web.sync_url")
		}
	}
	for _, field := range []struct{ name, value string }{
		{"archive.publisher_token_env", cfg.Archive.PublisherTokenEnv}, {"archive.reader_token_env", cfg.Archive.ReaderTokenEnv},
		{"archive.importer_token_env", cfg.Archive.ImporterTokenEnv}, {"web.admin_token_env", cfg.Web.AdminTokenEnv},
	} {
		if strings.TrimSpace(field.value) == "" {
			return fmt.Errorf("%s must not be empty", field.name)
		}
	}
	switch cfg.Blob.Driver {
	case "local":
		if strings.TrimSpace(cfg.Blob.Dir) == "" {
			return errors.New("blob.dir is required for local storage")
		}
	case "kodo":
		if strings.TrimSpace(cfg.Blob.Bucket) == "" {
			return errors.New("blob.bucket is required for Kodo")
		}
	default:
		return errors.New("blob.driver must be local or kodo")
	}
	return nil
}
