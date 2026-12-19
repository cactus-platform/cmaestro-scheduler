# Cactus Scheduler

The execution side of the [Cactus platform](https://github.com/cactus-platform/cactus): it picks up
invocation events for `@cactuize` functions and runs each one as a pod on the cluster.

> **Status: early foundation.** The application bootstrap, configuration, and connection,
> repository and service wiring are in place. The event consumer and pod launcher are not
> implemented yet.

## Role in the platform

When a request reaches a registered entrypoint, the API publishes an event with the path,
function name and arguments. The scheduler is meant to:

1. Consume the event.
2. Verify that the function exists.
3. Verify that the target node has enough resources.
4. Launch the function's image as a pod and wait for it to finish.
5. Return the output as the response body.

| Repository | Role |
| --- | --- |
| [cactus](https://github.com/cactus-platform/cactus) | API, CLI, build pipeline, deployment |
| [core](https://github.com/cactus-platform/core) | Shared models, repositories and storage clients (used here) |
| **scheduler** | This repository |
| [cactuskit](https://github.com/qerdinger/cactuskit) | Python SDK for declaring functions |
| [website](https://github.com/cactus-platform/website) | Marketing site |

## Layout

```
cmaestro-scheduler/
├── cmd/scheduler/            # entrypoint
└── internal/
    ├── bootstrap/            # builds the App from the environment and closes it
    │   └── collection/       # connections, repositories and services
    └── config/               # static and runtime configuration
```

## Development

Requires Go 1.26.3 or later. The module lives in `cmaestro-scheduler/`.

```sh
cd cmaestro-scheduler
go build ./...
go run ./cmd/scheduler
```

## Releases

Releases are automated with [semantic-release](https://semantic-release.gitbook.io) from
conventional commits on `main` (see `.releaserc` and `.github/workflows/release.yaml`).
Changes are listed in [CHANGELOG.md](CHANGELOG.md).

## License

[MIT](LICENSE)
