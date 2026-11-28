# Walkthrough — Bus Headway Detector (Dockerfile update)

## What changed

`Dockerfile` — dependency installation now uses a local wheelhouse instead of
`requirements.txt` + PyPI:

```dockerfile
COPY wheels /wheels
RUN pip install --no-cache-dir --no-index --find-links=/wheels aiokafka==0.11.0
```

Replaced:

```dockerfile
COPY requirements.txt .
RUN pip install --no-cache-dir --default-timeout=120 --retries 10 -r requirements.txt
```

Everything else in the Dockerfile (base image, env vars, source copy, non-root
user, `STOPSIGNAL SIGTERM`, `CMD`) is unchanged. No application source was
modified.

## Why

The build now installs `aiokafka==0.11.0` (plus its transitive deps) from the
vendored `wheels/` directory with `--no-index`, so the image build does not
reach out to PyPI.

`wheels/` contains:

- `aiokafka-0.11.0-cp311-cp311-manylinux_2_17_x86_64.manylinux2014_x86_64.whl`
- `async_timeout-5.0.1-py3-none-any.whl`
- `packaging-26.4-py3-none-any.whl`
- `typing_extensions-4.16.0-py3-none-any.whl`

## Build / publish

- Connector: **Bus Headway Detector**
- Type: `TRANSFORM`
- Version: `v1.3`
- Image: `bus-headway-detector-app`

Result: the image `bus-headway-detector-app:v1.3` already exists on the
platform (the first publish attempt started the build even though the
connection closed before confirmation). Re-publishing the same version is
rejected — a new version is required.

## Notes

- No test run was performed (per request).
- No build-cancel capability is exposed in this session, so no running build
  could be explicitly cancelled.
