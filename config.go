package configmapdynconfig

import "time"

// Config holds the configuration for the ConfigMap-backed dynamic config client.
//
// Minimal example:
//
//	cfg := Config{
//	    Namespace:     "temporal",
//	    ConfigMapName: "temporal-dynconfig",
//	    DataKey:       "config.yaml",
//	}
//	cfg.EnsureDefaults()
type Config struct {
	// Namespace is the Kubernetes namespace containing the ConfigMap.
	Namespace string `yaml:"namespace"`

	// ConfigMapName is the name of the ConfigMap. Defaults to "temporal-dynconfig".
	ConfigMapName string `yaml:"configMapName"`

	// DataKey is the key within ConfigMap.data that holds the YAML config.
	// Defaults to "config.yaml".
	DataKey string `yaml:"dataKey"`

	// ResyncPeriod is the full reload interval even without watch events.
	// Defaults to 5m.
	ResyncPeriod time.Duration `yaml:"resyncPeriod"`
}

// EnsureDefaults fills in default values for optional fields.
func (c *Config) EnsureDefaults() {
	if c.ConfigMapName == "" {
		c.ConfigMapName = "temporal-dynconfig"
	}
	if c.DataKey == "" {
		c.DataKey = "config.yaml"
	}
	if c.ResyncPeriod == 0 {
		c.ResyncPeriod = 5 * time.Minute
	}
}
