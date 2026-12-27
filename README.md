# Cactus Scheduler

The part of the [Cactus platform](https://github.com/cactus-platform/cactus) that decides **when** work begins: schedules, waiting Runs, retries
and what follows from a result. The Cactus API decides **whether and how**: it knows the releases and the access rules, and runs the functions.

It never starts a container, never reads a secret of a project, and nobody but the API may talk to it.

## How it works

| Package | Role |
| --- | --- |
| `internal/timer` | reads the cron triggers from the API every 15 seconds, and creates a Run for every tick |
| `internal/run` | claims Runs that are due, has the API execute them, and decides what follows |
| `internal/store` | Postgres: its own schema, `scheduler`, in the database of the API |
| `internal/cactus` | what it asks the API |
| `internal/server` | what the API asks it |

- **Several replicas** may share a database. A Run is claimed with `FOR UPDATE SKIP LOCKED` and a lease of one minute that is renewed. When a
  replica dies, another one takes over its Runs once their leases end.
- **A tick gives one Run**, however many replicas see it: the trigger and the scheduled time are unique together.
- **At least once.** When nobody knows how a Run went, it is tried again with the same id, 3 times at most. Functions that must not do something
  twice compare the id.
- A schedule does not overlap with itself, and fires once after a downtime.
- 429 and 503 mean busy: the Run waits, and that is not an attempt.

```text
waiting -> running -> succeeded | failed | canceled
   ^          |
   +----------+   an error with retries left, busy, or a result that was lost
```

## Settings

| Variable | Default | |
| --- | --- | --- |
| `CMAESTRO_API_URL` | required | address of the Cactus API |
| `CMAESTRO_SCHEDULER_TOKEN` | required | at least 24 characters; the API has the same one |
| `CMAESTRO_SQL_ENDPOINT`, `_PORT`, `_USER`, `_PASSWD`, `_DATABASE` | required, port `5432` | the database of the API |
| `PORT` | `8081` | |
| `SCHEDULER_WORKERS` | `128` | Runs that one replica executes at a time |
| `SCHEDULER_PER_PROJECT` | `32` | Runs of one project at a time, in all replicas |
| `SCHEDULER_POLL` | `15s` | how often triggers are read |
| `SCHEDULER_KEEP` | `720h` | how long finished Runs stay |

## Development

The module is in `cmaestro-scheduler/` and needs Go 1.26.3 or later. Tests that need a database are skipped without one. They use a Postgres on
this machine with `test` as user, password and database, and delete its schema `scheduler`:

```sh
cd cmaestro-scheduler
CACTUS_TEST_POSTGRES=5432 go test -p 1 ./...
```

To run it with the rest of Cactus, use `run.sh` of the [cactus](https://github.com/cactus-platform/cactus) repository.

## Releases

Releases are automated with [semantic-release](https://semantic-release.gitbook.io) from conventional commits on `main` (see `.releaserc` and
`.github/workflows/release.yaml`). Changes are listed in [CHANGELOG.md](CHANGELOG.md).

## License

[MIT](LICENSE)
