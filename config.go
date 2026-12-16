package gateway

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

// Config is the gateway's process configuration. All fields come from env
// vars so a Kubernetes Deployment can set them directly.
type Config struct {
	SessionListenAddress     string
	TransactionListenAddress string
	HealthListenAddress      string
	SSLCertPath              string
	SSLKeyPath               string
	RequireProxyHeader       bool
	DrainingTime             time.Duration
	ClientTCPUserTimeout     time.Duration
	BackendDialTimeout       time.Duration
	CancelTTL                time.Duration
	CancelRedisURL           string
	TenantNamespacePrefix    string
	BackendDomainSuffix      string
	MaxConnections           int64
}

// LoadConfigFromEnv reads the process environment, applying launch defaults.
func LoadConfigFromEnv() (Config, error) {
	cfg := Config{
		SessionListenAddress:     envString("SUPATYPE_GATEWAY_SESSION_LISTEN_ADDRESS", ":5432"),
		TransactionListenAddress: envString("SUPATYPE_GATEWAY_TRANSACTION_LISTEN_ADDRESS", ":6432"),
		HealthListenAddress:      envString("SUPATYPE_GATEWAY_HEALTH_LISTEN_ADDRESS", ":8089"),
		SSLCertPath:              envString("SUPATYPE_GATEWAY_TLS_CERT_PATH", ""),
		SSLKeyPath:               envString("SUPATYPE_GATEWAY_TLS_KEY_PATH", ""),
		CancelRedisURL:           envString("SUPATYPE_GATEWAY_CANCEL_REDIS_URL", ""),
		TenantNamespacePrefix:    envString("SUPATYPE_GATEWAY_TENANT_NAMESPACE_PREFIX", "project-"),
		BackendDomainSuffix:      envString("SUPATYPE_GATEWAY_BACKEND_DOMAIN_SUFFIX", "svc.cluster.local"),
	}
	var err error
	if cfg.RequireProxyHeader, err = envBool("SUPATYPE_GATEWAY_REQUIRE_PROXY_HEADER", true); err != nil {
		return Config{}, err
	}
	if cfg.DrainingTime, err = envDuration("SUPATYPE_GATEWAY_DRAINING_TIME", 5*time.Minute); err != nil {
		return Config{}, err
	}
	if cfg.ClientTCPUserTimeout, err = envDuration("SUPATYPE_GATEWAY_CLIENT_TCP_USER_TIMEOUT", 0); err != nil {
		return Config{}, err
	}
	if cfg.BackendDialTimeout, err = envDuration("SUPATYPE_GATEWAY_BACKEND_DIAL_TIMEOUT", 5*time.Second); err != nil {
		return Config{}, err
	}
	if cfg.CancelTTL, err = envDuration("SUPATYPE_GATEWAY_CANCEL_TTL", 24*time.Hour); err != nil {
		return Config{}, err
	}
	if cfg.MaxConnections, err = envInt64("SUPATYPE_GATEWAY_MAX_CONNECTIONS", 10000); err != nil {
		return Config{}, err
	}
	if err := cfg.Validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

func (c Config) Validate() error {
	if c.SSLCertPath == "" || c.SSLKeyPath == "" {
		return fmt.Errorf("SUPATYPE_GATEWAY_TLS_CERT_PATH and SUPATYPE_GATEWAY_TLS_KEY_PATH are required")
	}
	if c.SessionListenAddress == "" && c.TransactionListenAddress == "" {
		return fmt.Errorf("at least one Postgres listener must be configured")
	}
	if c.SessionListenAddress != "" && c.SessionListenAddress == c.TransactionListenAddress {
		return fmt.Errorf("session and transaction listeners must be different addresses")
	}
	if c.DrainingTime < 0 {
		return fmt.Errorf("draining time must not be negative")
	}
	if c.CancelTTL <= 0 {
		return fmt.Errorf("cancel TTL must be positive")
	}
	if c.MaxConnections < 0 {
		return fmt.Errorf("max connections must not be negative")
	}
	if c.TenantNamespacePrefix == "" {
		return fmt.Errorf("tenant namespace prefix must not be empty")
	}
	return nil
}

func envString(name, fallback string) string {
	if value, ok := os.LookupEnv(name); ok {
		return strings.TrimSpace(value)
	}
	return fallback
}

func envBool(name string, fallback bool) (bool, error) {
	raw, ok := os.LookupEnv(name)
	if !ok || strings.TrimSpace(raw) == "" {
		return fallback, nil
	}
	value, err := strconv.ParseBool(strings.TrimSpace(raw))
	if err != nil {
		return false, fmt.Errorf("%s: %w", name, err)
	}
	return value, nil
}

func envDuration(name string, fallback time.Duration) (time.Duration, error) {
	raw, ok := os.LookupEnv(name)
	if !ok || strings.TrimSpace(raw) == "" {
		return fallback, nil
	}
	value, err := time.ParseDuration(strings.TrimSpace(raw))
	if err != nil {
		return 0, fmt.Errorf("%s: %w", name, err)
	}
	return value, nil
}

func envInt64(name string, fallback int64) (int64, error) {
	raw, ok := os.LookupEnv(name)
	if !ok || strings.TrimSpace(raw) == "" {
		return fallback, nil
	}
	value, err := strconv.ParseInt(strings.TrimSpace(raw), 10, 64)
	if err != nil {
		return 0, fmt.Errorf("%s: %w", name, err)
	}
	return value, nil
}
