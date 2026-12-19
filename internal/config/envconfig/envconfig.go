// Package envconfig loads config.Config from the environment and a .env file.
// Only the real binary uses it; it pulls in os, so the core must not.
package envconfig

import (
	"os"

	"github.com/alipourhabibi/raft/internal/config"
	"github.com/caarlos0/env/v11"
	"github.com/joho/godotenv"
)

func Load() (*config.Config, error) {
	cfg := &config.Config{}
	if err := godotenv.Load(); err != nil && !os.IsNotExist(err) {
		return nil, err
	}
	if err := env.Parse(cfg); err != nil {
		return nil, err
	}

	return cfg, nil
}
