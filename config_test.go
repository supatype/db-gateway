package gateway

import (
	"testing"

	"github.com/supatype/db-gateway/kafka"
)

func validKafkaConfig() Config {
	return Config{
		SessionListenAddress:     ":5432",
		TransactionListenAddress: ":6432",
		KafkaListenAddress:       ":9092",
		SSLCertPath:              "tls.crt",
		SSLKeyPath:               "tls.key",
		CancelTTL:                1,
		TenantNamespacePrefix:    "project-",
		KafkaBackendPort:         9092,
		KafkaMaxFrameBytes:       kafka.DefaultMaxFrameBytes,
	}
}

func TestConfigAcceptsAKafkaListener(t *testing.T) {
	if err := validKafkaConfig().Validate(); err != nil {
		t.Fatal(err)
	}
}

func TestConfigRefusesBadKafkaSettings(t *testing.T) {
	cases := map[string]func(*Config){
		"shares the session address":     func(c *Config) { c.KafkaListenAddress = ":5432" },
		"shares the transaction address": func(c *Config) { c.KafkaListenAddress = ":6432" },
		"certificate without a key":      func(c *Config) { c.KafkaSSLCertPath = "kafka.crt" },
		"key without a certificate":      func(c *Config) { c.KafkaSSLKeyPath = "kafka.key" },
		"backend port zero":              func(c *Config) { c.KafkaBackendPort = 0 },
		"backend port too high":          func(c *Config) { c.KafkaBackendPort = 70000 },
		"frame limit below pre-login":    func(c *Config) { c.KafkaMaxFrameBytes = 1024 },
	}
	for name, change := range cases {
		t.Run(name, func(t *testing.T) {
			cfg := validKafkaConfig()
			change(&cfg)
			if err := cfg.Validate(); err == nil {
				t.Fatal("accepted")
			}
		})
	}
}
