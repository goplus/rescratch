// Package config 读取 rescratch YAML 配置并校验参数，不建立数据库连接。
package config

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// Config 是应用配置入口。后续模块按实际需要增加配置项。
type Config struct {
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
	// 顶层或 database 显式设为 null 时拒绝加载；省略字段沿用默认值。
	input := &struct {
		Database *Database `yaml:"database"`
	}{Database: &cfg.Database}
	decoder := yaml.NewDecoder(bytes.NewReader(data))
	decoder.KnownFields(true)
	if err := decoder.Decode(&input); err != nil {
		// YAML 类型错误可能包含输入值，因此不回显解析器的原始错误。
		return Config{}, errors.New("decode configuration: invalid YAML or unknown field")
	}
	if input == nil || input.Database == nil {
		return Config{}, errors.New("database must be a mapping")
	}
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		return Config{}, errors.New("configuration must contain exactly one YAML document")
	}
	if err := validateDatabaseScalars(data); err != nil {
		return Config{}, err
	}
	if err := cfg.Database.Validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

// YAML 解码到带默认值的结构体时会忽略 null、将小数截为整数；按原始标签检查显式配置。
func validateDatabaseScalars(data []byte) error {
	var input struct {
		Database map[string]yaml.Node `yaml:"database"`
	}
	if err := yaml.Unmarshal(data, &input); err != nil {
		return errors.New("decode configuration: invalid database mapping")
	}
	for key, value := range input.Database {
		if value.ShortTag() == "!!null" {
			return fmt.Errorf("database.%s must not be null", key)
		}
		switch key {
		case "port", "max_open_conns", "max_idle_conns":
			if value.ShortTag() != "!!int" {
				return fmt.Errorf("database.%s must be an integer", key)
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
