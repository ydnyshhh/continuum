# Security scope

Continuum's base runtime is for trusted offline fixtures. Only a fixed report-tool vocabulary is available to its reference policy. The runner executes installed trusted Python code and the platform's file APIs. The base fixture exposes neither a host shell nor a model endpoint to the policy.

The checkpoint tree rejects traversal, conflicting portable names, links, junctions, Windows reparse points, hardlinked files and unsupported file kinds. Size limits apply before parsing and materialization. The workspace existence and quiescence guarantee assumes a trusted root and sole runtime writer. Filesystem race protection against other host processes requires stronger OS isolation.

The evaluator receives frozen values and privately obtains its fixture assertion. The policy receives authorized transcript and budget only. Artifacts are local restricted data. Treat source fixtures and run directories as private and keep production credentials out of them.

The verified Docker fixture runs a registered guest program with bounded resources and no external network. The trusted single-host worker fixture uses loopback TLS and scoped grants. Its processes share the host trust boundary. The controlled Chromium fixture uses a synthetic loopback service. The provider adapter has an explicit endpoint and token accounting, verified against a local mock. See the [implementation boundaries](docs/architecture/limitations.md) and [milestone tracker](docs/architecture/milestones.md) for the exact boundary of each fixture.

## Supported version and reporting

This scope covers the local `0.1.0.dev0` build and the hosts in its support matrix. The owner has yet to designate a public-facing private disclosure channel or a support lifetime. If you already have a private channel to the repository owner, use it to provide the build, host and synthetic reproduction. Keep credentials, raw traces and runnable snapshots out of reports. The repository carries measurement records. Raw native VM snapshots stay in local evidence. Public distribution requires a named response owner, a private reporting channel and review of the advertised security boundary. A multi-tenant deployment requires a separate review. [Versioned release scope](docs/architecture/release-0.1.0.dev0.md)
