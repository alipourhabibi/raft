package config

// Config is a plain struct so the core (and the WASM simulation) can use it
// without env/.env loading. The env tags are read by internal/config/envconfig.
type Config struct {
	Port int `env:"PORT"`

	ElectionTimeoutStart uint64 `env:"ELECTION_TIMEOUT_START"`
	ElectionTimeoutEnd   uint64 `env:"ELECTION_TIMEOUT_END"`

	ID    string            `env:"ID"`
	Host  string            `env:"HOST"`
	Nodes map[string]string `env:"NODES"` // nodeID: url

	HeartbeatTimeout uint64 `env:"HEARTBEAT_TIMEOUT"`

	// how many ms one Tick moves logical time
	TickInterval uint64 `env:"TICK_INTERVAL" envDefault:"10"`

	RedisHost     string `env:"REDIS_HOST"`
	RedisPassword string `env:"REDIS_PASSWORD"`
	RedisDB       int    `env:"REDIS_DB"`

	DBType string `env:"DB_TYPE"`
}
