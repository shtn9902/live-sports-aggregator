package config

import (
	"fmt"
	"os"
	"strconv"
	"time"
)

// Config holds runtime configuration for the aggregator service.
type Config struct {
	DatabaseURL     string
	HTTPAddr        string
	PrimaryProvider string
	ProviderBURL    string
	PollInterval    time.Duration
	AutoMigrate     bool
}

// Load reads configuration from environment variables with sensible local defaults.
func Load() (Config, error) {
	cfg := Config{
		DatabaseURL:     getEnv("DATABASE_URL", "postgres://postgres:postgres@localhost:5432/sports_aggregator?sslmode=disable"),
		HTTPAddr:        getEnv("HTTP_ADDR", ":8080"),
		PrimaryProvider: getEnv("PRIMARY_PROVIDER", "provider-a"),
		ProviderBURL:    getEnv("PROVIDER_B_URL", "http://localhost:8082"),
		PollInterval:    2 * time.Second,
		AutoMigrate:     true,
	}

	if raw := os.Getenv("POLL_INTERVAL"); raw != "" {
		if raw == "0" {
			cfg.PollInterval = 0
		} else {
			d, err := time.ParseDuration(raw)
			if err != nil {
				return Config{}, fmt.Errorf("invalid POLL_INTERVAL %q: %w", raw, err)
			}
			if d < 0 {
				return Config{}, fmt.Errorf("POLL_INTERVAL must be >= 0, got %s", d)
			}
			cfg.PollInterval = d
		}
	}

	if raw := os.Getenv("AUTO_MIGRATE"); raw != "" {
		b, err := strconv.ParseBool(raw)
		if err != nil {
			return Config{}, fmt.Errorf("invalid AUTO_MIGRATE %q: %w", raw, err)
		}
		cfg.AutoMigrate = b
	}

	return cfg, nil
}

func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
