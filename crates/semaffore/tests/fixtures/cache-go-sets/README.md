Cache directories recorded from a locally built semaphore relay on a file connection: a flag file `f.yaml`, the flag
set files `flagsets/a.yaml` and `flagsets/b.yaml` (one test API key each), `pollInterval: 1s`.

- `two`: both flag sets served, then the relay stopped.
- `removed`: `flagsets/a.yaml` removed while the relay ran.
- `empty`: both flag set files removed before the next start.

The object files hold the API keys, so each is stored base64-encoded as `objects/<sha256>.b64`; a test decodes it.
