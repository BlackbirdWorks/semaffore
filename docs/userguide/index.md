---
layout: home

hero:
  name: 'Sema<abbr class="brand-ff" title="Feature Flag">FF</abbr>ore'
  text: 'Fast Rust <span class="text-ff">F</span>eature <span class="text-ff">F</span>lag relay'
  tagline: Keep YAML flag files in S3 or a local directory. Resolve segments from YAML or Valkey. Serve any OpenFeature SDK over OFREP.
  actions:
    - theme: brand
      text: Get started
      link: /relay-proxy/getting-started
    - theme: alt
      text: Guide overview
      link: /overview

features:
  - title: Same YAML as Semaphore
    details: Reuse Semaphore bootstrap files, flag files, flag set files, and segments documents for supported settings.
    link: /reference/bootstrap-keys
    linkText: Supported & refused keys
  - title: OpenFeature OFREP & SDKs
    details: Serves OFREP by default (SSE/WebSocket streams and in-process routes are opt-in). The only native SDK today is the Go SDK in Semaphore; a Rust SDK will be added later.
    link: /openfeature/ofrep
    linkText: OFREP and SDKs
  - title: Focused on S3 and Valkey
    details: Read flags from S3 or a local directory, resolve dynamic segments from Valkey, and export usage counts to Valkey.
    link: /relay-proxy/s3-and-valkey
    linkText: S3 and Valkey setup
  - title: Single binary, easy to operate
    details: Validate files offline with semaffore check, expose /info and health probes, and ship OpenTelemetry traces and metrics from one Rust binary.
    link: /tooling/check
    linkText: Check files
---
