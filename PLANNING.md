# temporal-configmap-dynconfig — Planning

## Goal

A Temporal dynamic config client backed by a **Kubernetes ConfigMap** instead of etcd. Intended as the dynamic config provider for the `temporal-stack` super-chart running on Kubernetes.

Mirrors `temporal-etcd-dynconfig` in API surface, behavior, and metrics — but replaces the etcd watch stream with a Kubernetes ConfigMap watch.

---

## Reference

- `~/devel/temporal-etcd-dynconfig` — the etcd implementation this mirrors
- `~/devel/temporal/temporal/common/dynamicconfig/` — server interfaces (`Client`, `NotifyingClient`, `ConstrainedValue`, `MakeKey`, etc.)

---

## Design

### ConfigMap shape

Unlike the etcd client (one etcd key per config setting), a ConfigMap stores everything as a single YAML document in one `data` key:

```yaml
# ConfigMap: temporal-dynconfig
data:
  config.yaml: |
    frontend.namespaceRPS.visibility:
      - value: 100
        constraints: {}
    matching.numTaskqueueReadPartitions:
      - value: 4
        constraints: {}
      - value: 1
        constraints:
          namespace: low-priority
```

This is identical in shape to Temporal's existing file-based dynamic config format, so the YAML parsing logic is a near-direct port.

### Interfaces to implement

Same as etcd client — wire into Temporal server with:
```go
temporal.WithDynamicConfigClient(client)
```

Must satisfy:
- `dynamicconfig.Client` — `GetValue(key) []ConstrainedValue`
- `dynamicconfig.NotifyingClient` — `Subscribe(f ClientUpdateFunc) (cancel func())`

Public API (matching etcd client):
```go
type Client interface {
    dynamicconfig.Client
    dynamicconfig.NotifyingClient

    WriteConfig(ctx, key, values) error   // patch the ConfigMap in-place
    DumpAll() map[string][]ConstrainedValue
    LogAll()
    Stop()
}
```

### Watch mechanism

- Use `k8s.io/client-go` to watch the ConfigMap resource
- On any `MODIFIED` event: re-parse `config.yaml`, diff against in-memory map, fire `Subscribe` callbacks for changed keys
- On watch stream error/reconnect: reload full ConfigMap, reopen watch — same supervisor loop as the etcd `watch()` / `watchOnce()` pattern
- Use `resourceVersion` from the watch response to avoid replaying events after reconnect (same as etcd revision tracking)

### Seed defaults

Same `defaults.yaml` embed + `seedDefaults()` logic:
- At startup, parse embedded `defaults.yaml`
- For each key not already present in the ConfigMap's `config.yaml`, add it
- Patch the ConfigMap once with all missing defaults (single API call, not one per key)
- Existing keys are never overwritten — user values always win

### Metrics

Same metric names as etcd client (for dashboard compatibility):
- `dynconfig_key_updates_total` (labels: `operation`, `key`)
- `dynconfig_watch_reconnects_total` (labels: `reason`)
- `dynconfig_watch_active` (gauge)
- `dynconfig_keys_loaded` (gauge)
- `dynconfig_load_duration_seconds`
- `dynconfig_write_total` (labels: `result`)

### WriteConfig

Reads the current ConfigMap, updates the relevant key in `config.yaml`, and patches it back. Used by CLI tooling and the seed job in the super-chart.

---

## Package structure

```
temporal-configmap-dynconfig/
  client.go         # Client interface + implementation (mirrors client.go in etcd project)
  provider.go       # NewConfigMapClient constructor + K8s client setup
  config.go         # Config struct (namespace, configmap name, kubeconfig path, etc.)
  atomic.go         # atomicValue[T] — copy from etcd project (no changes needed)
  defaults.yaml     # embedded baseline config (same as etcd project, kept in sync)
  go.mod
  README.md
```

---

## Config struct (planned)

```go
type Config struct {
    Namespace     string        // K8s namespace where the ConfigMap lives
    ConfigMapName string        // defaults to "temporal-dynconfig"
    DataKey       string        // key inside ConfigMap.data, defaults to "config.yaml"
    KubeconfigPath string       // empty = in-cluster config
    ResyncPeriod  time.Duration // how often to do a full reload even without watch events
}
```

---

## Super-chart integration

In the super-chart (`temporal-stack`):
- A ConfigMap named `temporal-dynconfig` is created from `values.yaml` entries
- Temporal server pods mount this client as a library (compiled into the server binary or injected via the custom server build from the Docker Compose repo)
- A Helm hook Job can call `WriteConfig` to seed initial values on first install

---

## Open Questions

| # | Question | Status |
|---|---|---|
| Q1 | Use `controller-runtime` client or raw `client-go`? `controller-runtime` is heavier but more ergonomic for watch. | **resolved: raw `client-go`** — keeps dependencies minimal, consistent with etcd project style |
| Q2 | In-cluster vs out-of-cluster config — should `KubeconfigPath: ""` auto-detect? (yes, standard pattern) | likely yes |
| Q3 | Should `WriteConfig` create the ConfigMap if it doesn't exist, or require it to exist? | open |
| Q4 | Keep `defaults.yaml` in sync with etcd project manually, or extract to a shared module? | open |

---

## TODO

- [ ] Initialize Go module (`github.com/temporalio/temporal-configmap-dynconfig`)
- [ ] Copy and adapt `atomic.go` from etcd project (no changes needed)
- [ ] Implement `config.go`
- [ ] Implement `provider.go` (K8s client setup, in-cluster detection)
- [ ] Implement `client.go` (ConfigMap watch loop, `GetValue`, `Subscribe`, `WriteConfig`, `DumpAll`, `LogAll`, `Stop`)
- [ ] Port `defaults.yaml` from etcd project
- [ ] Write README
- [ ] Resolve Q1–Q4
