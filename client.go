// Package configmapdynconfig implements a Temporal dynamic config client backed
// by a Kubernetes ConfigMap.
//
// Wire it into an OSS Temporal server with:
//
//	temporal.WithDynamicConfigClient(client)
//
// The ConfigMap stores all dynamic config in a single YAML document under the
// configured data key (default "config.yaml"):
//
//	data:
//	  config.yaml: |
//	    frontend.namespaceRPS.visibility:
//	      - value: 100
//	        constraints: {}
//	    matching.numTaskqueueReadPartitions:
//	      - value: 4
//	        constraints: {}
package configmapdynconfig

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/metrics"
	"gopkg.in/yaml.v3"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes"
)

//go:embed defaults.yaml
var defaultsYAML []byte

const (
	metricKeyUpdates      = "dynconfig_key_updates_total"
	metricWatchReconnects = "dynconfig_watch_reconnects_total"
	metricWatchActive     = "dynconfig_watch_active"
	metricKeysLoaded      = "dynconfig_keys_loaded"
	metricLoadDuration    = "dynconfig_load_duration_seconds"
	metricWriteTotal      = "dynconfig_write_total"
)

// Client extends dynamicconfig.Client with a Subscribe method for push-based
// updates and a WriteConfig method for programmatic writes.
//
// It implements both dynamicconfig.Client and dynamicconfig.NotifyingClient,
// so the Temporal server will use push notifications instead of polling.
type Client interface {
	dynamicconfig.Client
	dynamicconfig.NotifyingClient

	// WriteConfig updates a single key in the ConfigMap's config YAML. Intended
	// for CLI tooling and bootstrappers, not hot paths.
	WriteConfig(ctx context.Context, key dynamicconfig.Key, values []dynamicconfig.ConstrainedValue) error

	// DumpAll returns a snapshot of every key/value currently loaded in the
	// in-memory map. Keys are the string form of dynamicconfig.Key.
	// The returned map is a copy — safe to read after Stop.
	DumpAll() map[string][]dynamicconfig.ConstrainedValue

	// LogAll writes the full loaded config to the logger at INFO level.
	LogAll()

	// Stop cancels background goroutines. Call on server shutdown.
	Stop()
}

type (
	configValueMap map[dynamicconfig.Key][]dynamicconfig.ConstrainedValue

	yamlConstrainedValue struct {
		Constraints map[string]any `yaml:"constraints"`
		Value       any            `yaml:"value"`
	}

	client struct {
		lifecycleCtx   context.Context
		cancel         context.CancelFunc
		k8s            kubernetes.Interface
		namespace      string
		configMapName  string
		dataKey        string
		resyncPeriod   time.Duration
		logger         log.Logger
		metricsHandler metrics.Handler
		values atomicValue[configValueMap]

		subscriptions struct {
			sync.Mutex
			idx             int
			updateCallbacks map[int]dynamicconfig.ClientUpdateFunc
		}
	}
)

const requestTimeout = 5 * time.Second

// NewClient creates a dynamic config client backed by a Kubernetes ConfigMap.
// It loads config on startup, seeds missing defaults, then watches for changes.
//
// k8sClient must be a valid kubernetes.Interface (use kubernetes/fake for tests).
// Pass metrics.NoopMetricsHandler if you do not want metrics emitted.
func NewClient(
	ctx context.Context,
	k8sClient kubernetes.Interface,
	namespace, configMapName, dataKey string,
	logger log.Logger,
	metricsHandler metrics.Handler,
) (Client, error) {
	if k8sClient == nil {
		return nil, errors.New("k8s client is nil")
	}
	if namespace == "" {
		namespace = "default"
	}
	if configMapName == "" {
		configMapName = "temporal-dynconfig"
	}
	if dataKey == "" {
		dataKey = "config.yaml"
	}
	if metricsHandler == nil {
		metricsHandler = metrics.NoopMetricsHandler
	}

	c := &client{
		k8s:            k8sClient,
		namespace:      namespace,
		configMapName:  configMapName,
		dataKey:        dataKey,
		resyncPeriod:   5 * time.Minute,
		logger:         logger,
		metricsHandler: metricsHandler,
	}
	c.subscriptions.updateCallbacks = make(map[int]dynamicconfig.ClientUpdateFunc)
	c.lifecycleCtx, c.cancel = context.WithCancel(ctx)

	if err := c.ensureConfigMap(); err != nil {
		return nil, fmt.Errorf("ensure ConfigMap: %w", err)
	}

	if err := c.loadAll(); err != nil {
		return nil, fmt.Errorf("initial load: %w", err)
	}

	c.seedDefaults()

	go c.watchLoop()
	return c, nil
}

// Stop cancels lifecycle goroutines.
func (c *client) Stop() {
	c.cancel()
}

// ensureConfigMap creates the ConfigMap if it does not exist.
func (c *client) ensureConfigMap() error {
	ctx, cancel := context.WithTimeout(c.lifecycleCtx, requestTimeout)
	defer cancel()

	_, err := c.k8s.CoreV1().ConfigMaps(c.namespace).Get(ctx, c.configMapName, metav1.GetOptions{})
	if err == nil {
		return nil
	}
	if !apierrors.IsNotFound(err) {
		return err
	}
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      c.configMapName,
			Namespace: c.namespace,
		},
		Data: map[string]string{
			c.dataKey: "",
		},
	}
	_, err = c.k8s.CoreV1().ConfigMaps(c.namespace).Create(ctx, cm, metav1.CreateOptions{})
	return err
}

// loadAll reads the ConfigMap and populates the in-memory cache.
func (c *client) loadAll() error {
	start := time.Now()
	ctx, cancel := context.WithTimeout(c.lifecycleCtx, requestTimeout)
	defer cancel()

	cm, err := c.k8s.CoreV1().ConfigMaps(c.namespace).Get(ctx, c.configMapName, metav1.GetOptions{})
	if err != nil {
		return err
	}
	newMap, err := c.parseConfigMap(cm)
	if err != nil {
		return err
	}

	// Compute changed keys relative to the previous map.
	oldMap, _ := c.values.Load()
	changed := diffMaps(oldMap, newMap)
	c.values.Store(newMap)

	c.metricsHandler.Gauge(metricKeysLoaded).Record(float64(len(newMap)))
	c.metricsHandler.Timer(metricLoadDuration).Record(time.Since(start))

	if len(changed) > 0 {
		for k := range changed {
			c.metricsHandler.Counter(metricKeyUpdates).Record(1,
				metrics.StringTag("operation", "DynamicConfigUpdate"),
				metrics.StringTag("key", k.String()),
			)
		}
		c.fireSubscriptions(changed)
	}
	return nil
}

// parseConfigMap extracts config values from the ConfigMap data key.
func (c *client) parseConfigMap(cm *corev1.ConfigMap) (configValueMap, error) {
	newMap := make(configValueMap)
	data, ok := cm.Data[c.dataKey]
	if !ok || strings.TrimSpace(data) == "" {
		return newMap, nil
	}

	var raw map[string][]yamlConstrainedValue
	if err := yaml.Unmarshal([]byte(data), &raw); err != nil {
		return nil, fmt.Errorf("parse config YAML: %w", err)
	}

	for keyName, yvs := range raw {
		key := dynamicconfig.MakeKey(keyName)
		cvs := make([]dynamicconfig.ConstrainedValue, 0, len(yvs))
		for _, yv := range yvs {
			val, err := normalizeKeys(yv.Value)
			if err != nil {
				c.logger.Error("failed to normalize value for key",
					tag.Key(keyName), tag.Error(err))
				continue
			}
			cvs = append(cvs, dynamicconfig.ConstrainedValue{
				Value:       val,
				Constraints: c.parseConstraints(yv.Constraints),
			})
		}
		newMap[key] = cvs
	}
	return newMap, nil
}

// WriteConfig updates a single key in the ConfigMap. The ConfigMap is read,
// the key is inserted/replaced, and then the ConfigMap is updated.
func (c *client) WriteConfig(ctx context.Context, key dynamicconfig.Key, values []dynamicconfig.ConstrainedValue) error {
	ctx2, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()

	cm, err := c.k8s.CoreV1().ConfigMaps(c.namespace).Get(ctx2, c.configMapName, metav1.GetOptions{})
	if err != nil {
		return fmt.Errorf("get ConfigMap: %w", err)
	}

	raw, err := c.readRawMap(cm)
	if err != nil {
		return err
	}

	yvs := make([]yamlConstrainedValue, 0, len(values))
	for _, v := range values {
		yv := yamlConstrainedValue{Value: v.Value, Constraints: constraintsToMap(v.Constraints)}
		yvs = append(yvs, yv)
	}
	raw[key.String()] = yvs

	b, err := yaml.Marshal(raw)
	if err != nil {
		return fmt.Errorf("marshal config YAML: %w", err)
	}

	if cm.Data == nil {
		cm.Data = make(map[string]string)
	}
	cm.Data[c.dataKey] = string(b)

	ctx3, cancel3 := context.WithTimeout(ctx, requestTimeout)
	defer cancel3()
	if _, err := c.k8s.CoreV1().ConfigMaps(c.namespace).Update(ctx3, cm, metav1.UpdateOptions{}); err != nil {
		c.metricsHandler.Counter(metricWriteTotal).Record(1, metrics.StringTag("result", "error"))
		return fmt.Errorf("update ConfigMap: %w", err)
	}

	c.metricsHandler.Counter(metricWriteTotal).Record(1, metrics.StringTag("result", "success"))
	c.logger.Info("wrote dynamic config to ConfigMap", tag.NewStringTag("key", key.String()))

	// Eager reload so the in-memory cache is immediately consistent.
	if err := c.loadAll(); err != nil {
		c.logger.Error("failed to reload config after write", tag.Error(err))
	}
	return nil
}

// GetValue returns the constrained values for key from the in-memory cache.
func (c *client) GetValue(key dynamicconfig.Key) []dynamicconfig.ConstrainedValue {
	values, ok := c.values.Load()
	if !ok {
		return nil
	}
	return values[key]
}

// DumpAll returns a snapshot of every loaded key/value.
func (c *client) DumpAll() map[string][]dynamicconfig.ConstrainedValue {
	values, ok := c.values.Load()
	if !ok {
		return nil
	}
	out := make(map[string][]dynamicconfig.ConstrainedValue, len(values))
	for k, v := range values {
		out[k.String()] = v
	}
	return out
}

// LogAll logs every currently loaded key at INFO level.
func (c *client) LogAll() {
	values, ok := c.values.Load()
	if !ok {
		c.logger.Info("dynamic config map not yet loaded")
		return
	}
	if len(values) == 0 {
		c.logger.Info("dynamic config map is empty")
		return
	}
	c.logger.Info("dynamic config dump start", tag.NewInt("totalKeys", len(values)))
	for k, cvs := range values {
		var b strings.Builder
		appendCVs(&b, cvs)
		c.logger.Info("dynamic config entry",
			tag.NewStringTag("key", k.String()),
			tag.NewStringTag("values", b.String()),
		)
	}
	c.logger.Info("dynamic config dump end")
}

// Subscribe registers f to be called whenever any dynamic config value changes.
func (c *client) Subscribe(f dynamicconfig.ClientUpdateFunc) (cancel func()) {
	c.subscriptions.Lock()
	defer c.subscriptions.Unlock()
	c.subscriptions.idx++
	id := c.subscriptions.idx
	c.subscriptions.updateCallbacks[id] = f
	return func() {
		c.subscriptions.Lock()
		defer c.subscriptions.Unlock()
		delete(c.subscriptions.updateCallbacks, id)
	}
}

// watchLoop supervises a Kubernetes Watch stream on the ConfigMap. It
// reconnects after errors, and also does a full resync on the resyncPeriod
// timer to guard against missed events.
func (c *client) watchLoop() {
	c.metricsHandler.Gauge(metricWatchActive).Record(1)
	defer c.metricsHandler.Gauge(metricWatchActive).Record(0)

	backoff := 100 * time.Millisecond
	const maxBackoff = 30 * time.Second

	for {
		if c.lifecycleCtx.Err() != nil {
			return
		}

		cancelled := c.watchOnce()
		if cancelled {
			return
		}

		c.metricsHandler.Counter(metricWatchReconnects).Record(1, metrics.StringTag("reason", "stream_ended"))

		select {
		case <-c.lifecycleCtx.Done():
			return
		case <-time.After(backoff):
		}

		if err := c.loadAll(); err != nil {
			c.logger.Error("reload after watch failure failed; will retry", tag.Error(err))
			backoff = min(backoff*2, maxBackoff)
			continue
		}
		backoff = 100 * time.Millisecond
	}
}

// watchOnce opens one Watch stream and processes events until it ends.
// Returns true if the lifecycle context was cancelled (caller should exit).
func (c *client) watchOnce() (cancelled bool) {
	ctx, cancel := context.WithCancel(c.lifecycleCtx)
	defer cancel()

	watcher, err := c.k8s.CoreV1().ConfigMaps(c.namespace).Watch(ctx, metav1.ListOptions{
		FieldSelector: "metadata.name=" + c.configMapName,
	})
	if err != nil {
		if ctx.Err() != nil {
			return true
		}
		c.logger.Error("failed to start ConfigMap watch", tag.Error(err))
		return false
	}
	defer watcher.Stop()

	resync := time.NewTicker(c.resyncPeriod)
	defer resync.Stop()

	for {
		select {
		case <-c.lifecycleCtx.Done():
			return true

		case <-resync.C:
			if err := c.loadAll(); err != nil {
				c.logger.Error("resync reload failed", tag.Error(err))
			}

		case event, ok := <-watcher.ResultChan():
			if !ok {
				// Channel closed — reconnect.
				return false
			}
			if event.Type == watch.Error {
				c.logger.Warn("ConfigMap watch error event; reconnecting")
				return false
			}
			if event.Type == watch.Modified {
				cm, ok := event.Object.(*corev1.ConfigMap)
				if !ok {
					continue
				}
				newMap, err := c.parseConfigMap(cm)
				if err != nil {
					c.logger.Error("failed to parse ConfigMap after watch event", tag.Error(err))
					continue
				}
				oldMap, _ := c.values.Load()
				changed := diffMaps(oldMap, newMap)
				c.values.Store(newMap)
				c.metricsHandler.Gauge(metricKeysLoaded).Record(float64(len(newMap)))
				if len(changed) > 0 {
					for k := range changed {
						c.metricsHandler.Counter(metricKeyUpdates).Record(1,
							metrics.StringTag("operation", "DynamicConfigUpdate"),
							metrics.StringTag("key", k.String()),
						)
					}
					c.fireSubscriptions(changed)
				}
			}
		}
	}
}

func (c *client) fireSubscriptions(changed map[dynamicconfig.Key][]dynamicconfig.ConstrainedValue) {
	var subs []dynamicconfig.ClientUpdateFunc
	c.subscriptions.Lock()
	for _, s := range c.subscriptions.updateCallbacks {
		subs = append(subs, s)
	}
	c.subscriptions.Unlock()
	for _, s := range subs {
		s(changed)
	}
}

// diffMaps returns entries in newMap that differ from oldMap (new or changed).
func diffMaps(oldMap, newMap configValueMap) map[dynamicconfig.Key][]dynamicconfig.ConstrainedValue {
	changed := make(map[dynamicconfig.Key][]dynamicconfig.ConstrainedValue)
	for k, newVs := range newMap {
		oldVs := oldMap[k]
		if !constrainedValuesEqual(oldVs, newVs) {
			changed[k] = newVs
		}
	}
	// Keys removed from the map.
	for k := range oldMap {
		if _, exists := newMap[k]; !exists {
			changed[k] = nil
		}
	}
	return changed
}

func constrainedValuesEqual(a, b []dynamicconfig.ConstrainedValue) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if fmt.Sprintf("%v", a[i]) != fmt.Sprintf("%v", b[i]) {
			return false
		}
	}
	return true
}

// readRawMap reads the current config YAML from a ConfigMap into a raw map
// suitable for modification and re-marshaling.
func (c *client) readRawMap(cm *corev1.ConfigMap) (map[string][]yamlConstrainedValue, error) {
	raw := make(map[string][]yamlConstrainedValue)
	data, ok := cm.Data[c.dataKey]
	if !ok || strings.TrimSpace(data) == "" {
		return raw, nil
	}
	if err := yaml.Unmarshal([]byte(data), &raw); err != nil {
		return nil, fmt.Errorf("parse config YAML: %w", err)
	}
	return raw, nil
}

// constraintsToMap converts a dynamicconfig.Constraints to a map for YAML output.
func constraintsToMap(cs dynamicconfig.Constraints) map[string]any {
	m := make(map[string]any)
	if cs.Namespace != "" {
		m["namespace"] = cs.Namespace
	}
	if cs.NamespaceID != "" {
		m["namespaceId"] = cs.NamespaceID
	}
	if cs.TaskQueueName != "" {
		m["taskQueueName"] = cs.TaskQueueName
	}
	if cs.TaskQueueType != 0 {
		m["taskType"] = cs.TaskQueueType.String()
	}
	if cs.TaskType != 0 {
		m["historyTaskType"] = cs.TaskType.String()
	}
	if cs.ShardID != 0 {
		m["shardId"] = cs.ShardID
	}
	if cs.Destination != "" {
		m["destination"] = cs.Destination
	}
	return m
}

// parseConstraints converts the raw YAML map into dynamicconfig.Constraints.
func (c *client) parseConstraints(m map[string]any) dynamicconfig.Constraints {
	var cs dynamicconfig.Constraints
	for k, v := range m {
		switch strings.ToLower(k) {
		case "namespace":
			if s, ok := v.(string); ok {
				cs.Namespace = s
			} else {
				c.logger.Error("namespace constraint must be a string")
			}
		case "namespaceid":
			if s, ok := v.(string); ok {
				cs.NamespaceID = s
			} else {
				c.logger.Error("namespaceId constraint must be a string")
			}
		case "taskqueuename":
			if s, ok := v.(string); ok {
				cs.TaskQueueName = s
			} else {
				c.logger.Error("taskQueueName constraint must be a string")
			}
		case "tasktype":
			switch v := v.(type) {
			case string:
				t, err := enumspb.TaskQueueTypeFromString(v)
				if err != nil {
					c.logger.Error("invalid taskType value", tag.Error(err))
				} else if t > enumspb.TASK_QUEUE_TYPE_UNSPECIFIED {
					cs.TaskQueueType = t
				}
			case int:
				if v > int(enumspb.TASK_QUEUE_TYPE_UNSPECIFIED) {
					cs.TaskQueueType = enumspb.TaskQueueType(v)
				}
			default:
				c.logger.Error("taskType must be a string (Workflow/Activity) or int")
			}
		case "historytasktype":
			switch v := v.(type) {
			case string:
				t, err := enumsspb.TaskTypeFromString(v)
				if err != nil {
					c.logger.Error("invalid historyTaskType value", tag.Error(err))
				} else if t > enumsspb.TASK_TYPE_UNSPECIFIED {
					cs.TaskType = t
				}
			case int:
				cs.TaskType = enumsspb.TaskType(v)
			default:
				c.logger.Error("historyTaskType must be a string or int")
			}
		case "shardid":
			if v, ok := v.(int); ok {
				cs.ShardID = int32(v)
			} else {
				c.logger.Error("shardId constraint must be an integer")
			}
		case "destination":
			if s, ok := v.(string); ok {
				cs.Destination = s
			} else {
				c.logger.Error("destination constraint must be a string")
			}
		default:
			c.logger.Error("unknown constraint type", tag.Key(k))
		}
	}
	return cs
}

// normalizeKeys recursively converts map[any]any (produced by gopkg.in/yaml.v3
// for nested maps) to map[string]any so downstream code can use type assertions.
func normalizeKeys(v any) (any, error) {
	switch v := v.(type) {
	case map[any]any:
		out := make(map[string]any, len(v))
		for key, val := range v {
			sk, ok := key.(string)
			if !ok {
				return nil, errors.New("map key is not a string")
			}
			nv, err := normalizeKeys(val)
			if err != nil {
				return nil, err
			}
			out[sk] = nv
		}
		return out, nil
	case []any:
		out := make([]any, len(v))
		for i, item := range v {
			nv, err := normalizeKeys(item)
			if err != nil {
				return nil, err
			}
			out[i] = nv
		}
		return out, nil
	default:
		return v, nil
	}
}

// seedDefaults writes any key from the embedded defaults.yaml that does not
// already exist in the ConfigMap. Existing keys are never touched.
func (c *client) seedDefaults() {
	defaults, err := parseDefaultsFile(defaultsYAML)
	if err != nil {
		c.logger.Error("configmap dynconfig: failed to parse embedded defaults", tag.Error(err))
		return
	}

	current, ok := c.values.Load()
	if !ok {
		current = make(configValueMap)
	}

	existing := make(map[string]struct{}, len(current))
	for k := range current {
		existing[k.String()] = struct{}{}
	}

	// Collect missing keys. Normalize key names the same way MakeKey does
	// (lowercase) so that camelCase keys in defaults.yaml match the
	// lowercase keys produced by dynamicconfig.MakeKey during loadAll.
	missing := make(map[string]string)
	for rawKeyName, valStr := range defaults {
		normalizedKey := dynamicconfig.MakeKey(rawKeyName).String()
		if _, exists := existing[normalizedKey]; !exists {
			missing[rawKeyName] = valStr
		}
	}
	if len(missing) == 0 {
		return
	}

	ctx, cancel := context.WithTimeout(c.lifecycleCtx, requestTimeout)
	defer cancel()

	cm, err := c.k8s.CoreV1().ConfigMaps(c.namespace).Get(ctx, c.configMapName, metav1.GetOptions{})
	if err != nil {
		c.logger.Error("configmap dynconfig: failed to get ConfigMap for seeding defaults", tag.Error(err))
		return
	}

	raw, err := c.readRawMap(cm)
	if err != nil {
		c.logger.Error("configmap dynconfig: failed to read raw map for seeding defaults", tag.Error(err))
		return
	}

	seeded := 0
	for rawKeyName, valStr := range missing {
		var yvs []yamlConstrainedValue
		if err := yaml.Unmarshal([]byte(valStr), &yvs); err != nil {
			c.logger.Error("configmap dynconfig: failed to parse default value",
				tag.NewStringTag("key", rawKeyName), tag.Error(err))
			continue
		}
		// Write the normalized (lowercase) key to avoid duplicate YAML entries
		// when WriteConfig later uses key.String() (lowercase form).
		normalizedKey := dynamicconfig.MakeKey(rawKeyName).String()
		raw[normalizedKey] = yvs
		c.logger.Info("configmap dynconfig: seeded default", tag.NewStringTag("key", normalizedKey))
		seeded++
	}

	if seeded == 0 {
		return
	}

	b, err := yaml.Marshal(raw)
	if err != nil {
		c.logger.Error("configmap dynconfig: failed to marshal config after seeding defaults", tag.Error(err))
		return
	}

	if cm.Data == nil {
		cm.Data = make(map[string]string)
	}
	cm.Data[c.dataKey] = string(b)

	ctx2, cancel2 := context.WithTimeout(c.lifecycleCtx, requestTimeout)
	defer cancel2()
	if _, err := c.k8s.CoreV1().ConfigMaps(c.namespace).Update(ctx2, cm, metav1.UpdateOptions{}); err != nil {
		c.logger.Error("configmap dynconfig: failed to patch ConfigMap with defaults", tag.Error(err))
		return
	}

	c.logger.Info("configmap dynconfig: finished seeding defaults", tag.NewInt("count", seeded))
	if err := c.loadAll(); err != nil {
		c.logger.Error("configmap dynconfig: failed to reload after seeding defaults", tag.Error(err))
	}
}

// parseDefaultsFile parses the embedded defaults.yaml into a map of
// key name → marshaled YAML value string.
func parseDefaultsFile(data []byte) (map[string]string, error) {
	var raw map[string]any
	if err := yaml.Unmarshal(data, &raw); err != nil {
		return nil, fmt.Errorf("parse defaults YAML: %w", err)
	}
	out := make(map[string]string, len(raw))
	for k, v := range raw {
		b, err := yaml.Marshal(v)
		if err != nil {
			return nil, fmt.Errorf("marshal default for key %s: %w", k, err)
		}
		out[k] = strings.TrimSpace(string(b))
	}
	return out, nil
}

func appendCVs(b *strings.Builder, cvs []dynamicconfig.ConstrainedValue) {
	if cvs == nil {
		b.WriteString("nil")
		return
	}
	b.WriteByte('[')
	for i, cv := range cvs {
		if i > 0 {
			b.WriteByte(' ')
		}
		fmt.Fprintf(b, "{constraints:%+v value:%v}", cv.Constraints, cv.Value)
	}
	b.WriteByte(']')
}

// min returns the smaller of a and b.
func min(a, b time.Duration) time.Duration {
	if a < b {
		return a
	}
	return b
}

