# Deploy on Kubernetes

Run Semaffore on Kubernetes as an ordinary `Deployment` behind a `Service`. Use this page as a starting manifest for production.

The relay keeps no data of its own, so you can add replicas freely. Each one reads S3 by itself. They share Valkey only if you use Valkey segments or usage counts.

## Recommended pod layout

- Separate the client port (`api`, `:1031`) from the ops port (`ops`, `:1032` on the pod interface, omitted from the client `Service` and restricted with a `NetworkPolicy` so kubelet `httpGet` probes reach it without exposing `/info` externally).
- Set `maxConnections` on the `api` listener only — never on `ops`, so probes never queue behind client traffic.
- Set `terminationGracePeriodSeconds` higher than `server.shutdown.drainDelay + server.shutdown.timeout + exporter drainTimeout + 8s`.
- Run as a non-root user with a read-only root filesystem (mounting an `emptyDir` if you enable `cacheDir`).
- Pass secrets (such as `VALKEY_PASSWORD`) from Kubernetes Secrets via environment variables or mounted files referenced with `fromEnv` / `fromFile`.

## Example manifests

```yaml
apiVersion: v1
kind: ServiceAccount
metadata:
  name: semaffore
---
apiVersion: v1
kind: ConfigMap
metadata:
  name: semaffore-config
data:
  bootstrap.yaml: |
    version: 2
    connections:
      control:
        type: s3
        region: us-east-1
        bucket: <your-bucket>
      audiences:
        type: valkey
        addresses:
          - valkey.internal:6379
        password:
          fromEnv: VALKEY_PASSWORD
        tls:
          enable: true
        startup: wait
    flagSets:
      pollInterval: 30s
      jitter: 0.1
      sources:
        - connection: control
          prefix: flagsets/
    segments:
      waitForStores: true
      # Defaults keep the circuit breaker on. Customize
      # with segments.resolver.default.breaker ({enabled, failures, cooldown}).
    server:
      listeners:
        - name: api
          address: ":1031"
          maxConnections: 5000
        - name: ops
          role: ops
          address: ":1032"
      shutdown:
        drainDelay: 15s
        timeout: 15s
    observability:
      logging:
        level: info
        format: json
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: semaffore
spec:
  replicas: 3
  selector:
    matchLabels:
      app: semaffore
  template:
    metadata:
      labels:
        app: semaffore
    spec:
      serviceAccountName: semaffore
      terminationGracePeriodSeconds: 50
      securityContext:
        runAsNonRoot: true
        seccompProfile:
          type: RuntimeDefault
      containers:
        - name: semaffore
          image: ghcr.io/blackbirdworks/semaffore:v1.0.0
          # With an image of v1.0.1 or later, this can stand in for SEMAPHORE_CONFIG:
          # args: ["--config=/etc/semaffore/bootstrap.yaml"]
          env:
            - name: SEMAPHORE_CONFIG
              value: /etc/semaffore/bootstrap.yaml
            - name: VALKEY_PASSWORD
              valueFrom:
                secretKeyRef:
                  name: semaffore-valkey
                  key: password
          ports:
            - name: api
              containerPort: 1031
            - name: ops
              containerPort: 1032
          startupProbe:
            httpGet:
              path: /startupz
              port: ops
            periodSeconds: 2
            failureThreshold: 30
          readinessProbe:
            httpGet:
              path: /readyz
              port: ops
            periodSeconds: 5
          livenessProbe:
            httpGet:
              path: /livez
              port: ops
            periodSeconds: 10
          securityContext:
            allowPrivilegeEscalation: false
            readOnlyRootFilesystem: true
            capabilities:
              drop: ["ALL"]
          volumeMounts:
            - name: config
              mountPath: /etc/semaffore
              readOnly: true
      volumes:
        - name: config
          configMap:
            name: semaffore-config
---
apiVersion: v1
kind: Service
metadata:
  name: semaffore
spec:
  selector:
    app: semaffore
  ports:
    - name: http
      port: 1031
      targetPort: api
---
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata:
  name: semaffore-ingress
spec:
  podSelector:
    matchLabels:
      app: semaffore
  policyTypes:
    - Ingress
  ingress:
    - ports:
        - protocol: TCP
          port: api
```

The `NetworkPolicy` requires a cluster CNI that enforces network policies. It allows pod-to-pod ingress to the `api` port only (keeping `/info` on `:1032` blocked from other pods while host-local kubelet probes still reach it). Add a `from` selector under `ingress` if you want to restrict `api` to specific namespaces or pods.

## Memory sizing tip

If your pods run with tight memory limits and moderate flag counts, consider setting `MIMALLOC_ALLOW_THP=0` on the container environment to lower memory use when idle. See [Run, reload and stop](run-reload-stop.md#memory-allocator-tuning).

If you use `POST /v1/data/collector`, size pod memory with `server.collector.maxBodySize` in mind (all collector requests together can briefly use up to about 45 times `maxBodySize` of memory: 720 MiB at the default `maxBodySize` of `16MiB`; lower it if pods are small).

Next: [Troubleshooting](troubleshooting.md).
