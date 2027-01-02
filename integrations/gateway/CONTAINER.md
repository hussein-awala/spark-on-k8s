# Build the gateway image

From the repository root, build the image from the gateway directory and check
the entrypoint without credentials or network access.

```bash
docker build --tag spark-on-k8s-gateway:dev integrations/gateway
docker run --rm --network none --read-only --tmpfs /tmp:rw,nosuid,nodev \
  spark-on-k8s-gateway:dev --help
```

The build pins the Python and uv images by digest and installs the runtime
dependencies from the gateway lockfile with hash verification. The controller
uses the released SDK and Spark Connect Python client. The build installs the
gateway wheel and checks both registry and batch scheduler migrations, the
console bundle and client imports as UID and GID 10001. The Docker context uses
an allowlist. Include every new migration in `.dockerignore` and verify its
installed resource in the final build stage.

Use the same image digest for migration, serving, controller and optional
[scheduler](SCHEDULER.md) roles.
Supply the role and `--config` at runtime. Mount configuration, certificates
and credentials as read-only files, with a writable `/tmp`. The
[deployment chart](chart/) configures these mounts. Keep credentials outside
the image and its build context.
