package store

import (
	"context"
	"fmt"
)

// migrations bring the schema up to date. Never change one that was released: add another.
var migrations = []string{
	`
CREATE TABLE schedules (
	id          text PRIMARY KEY, -- of the trigger: another one when anything about it changes
	project     uuid NOT NULL,
	environment text NOT NULL,
	function    text NOT NULL,
	schedule    text NOT NULL,
	timezone    text NOT NULL,
	policy      jsonb NOT NULL,
	next_at     timestamptz NOT NULL
);
CREATE INDEX schedules_next ON schedules (next_at);

CREATE TABLE runs (
	id           uuid PRIMARY KEY,
	project      uuid NOT NULL,
	environment  text NOT NULL,
	kind         text NOT NULL,
	function     text NOT NULL DEFAULT '',
	queue        text NOT NULL DEFAULT '',
	trigger      text NOT NULL DEFAULT '',
	scheduled_at timestamptz,
	state        text NOT NULL,
	input        jsonb,
	result       jsonb,
	error_code   text NOT NULL DEFAULT '',
	error        text NOT NULL DEFAULT '',
	policy       jsonb NOT NULL,
	creator      text NOT NULL DEFAULT '',
	parent       uuid,
	root         uuid NOT NULL,
	depth        int NOT NULL DEFAULT 0,
	since        timestamptz NOT NULL,
	attempts     int NOT NULL DEFAULT 0, -- that the function used up
	tries        int NOT NULL DEFAULT 0, -- all of them
	unknowns     int NOT NULL DEFAULT 0, -- whose result was lost
	waits        int NOT NULL DEFAULT 0, -- in a row, because something was busy
	due_at       timestamptz NOT NULL,
	lease        uuid,
	lease_until  timestamptz,
	canceling    boolean NOT NULL DEFAULT false,
	created_at   timestamptz NOT NULL,
	started_at   timestamptz,
	finished_at  timestamptz
);
-- However many schedulers see a tick, it gives one Run.
CREATE UNIQUE INDEX runs_tick ON runs (trigger, scheduled_at) WHERE scheduled_at IS NOT NULL;
CREATE INDEX runs_due ON runs (project, due_at) WHERE state = 'waiting';
CREATE INDEX runs_leases ON runs (lease_until) WHERE state = 'running';
CREATE INDEX runs_list ON runs (project, created_at DESC, id DESC);
CREATE INDEX runs_root ON runs (root);
CREATE INDEX runs_open ON runs (trigger) WHERE state IN ('waiting', 'running') AND trigger <> '';
CREATE INDEX runs_old ON runs (finished_at) WHERE finished_at IS NOT NULL;

CREATE TABLE attempts (
	run         uuid NOT NULL REFERENCES runs (id) ON DELETE CASCADE,
	number      int NOT NULL,
	started_at  timestamptz NOT NULL,
	finished_at timestamptz,
	outcome     text NOT NULL DEFAULT '',
	status      int NOT NULL DEFAULT 0,
	error_code  text NOT NULL DEFAULT '',
	error       text NOT NULL DEFAULT '',
	invocation  text NOT NULL DEFAULT '',
	PRIMARY KEY (run, number)
);`,
	`
-- A workflow is a Run that has a plan, and its calls are Runs of their own. Between two
-- steps it is running, but no scheduler has a lease on it: due_at says when to look again.
ALTER TABLE runs
	ADD COLUMN workflow uuid REFERENCES runs (id) ON DELETE CASCADE, -- that this Run is a step of
	ADD COLUMN step     text NOT NULL DEFAULT '',
	ADD COLUMN release  text NOT NULL DEFAULT '',
	ADD COLUMN plan     jsonb,
	ADD COLUMN deadline timestamptz;
DROP INDEX runs_due;
CREATE INDEX runs_due ON runs (project, due_at) WHERE lease IS NULL AND state IN ('waiting', 'running');
CREATE INDEX runs_steps ON runs (workflow) WHERE workflow IS NOT NULL;

CREATE TABLE steps (
	run         uuid NOT NULL REFERENCES runs (id) ON DELETE CASCADE,
	number      int NOT NULL,
	name        text NOT NULL,
	kind        text NOT NULL,
	state       text NOT NULL,
	function    text NOT NULL DEFAULT '',
	event       text NOT NULL DEFAULT '',
	child       uuid,
	result      jsonb,
	error_code  text NOT NULL DEFAULT '',
	error       text NOT NULL DEFAULT '',
	until       timestamptz,
	started_at  timestamptz NOT NULL,
	finished_at timestamptz,
	PRIMARY KEY (run, number),
	UNIQUE (run, name)
);

-- Events that no step has used yet: they can come before the step that waits for them.
CREATE TABLE events (
	id   bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
	run  uuid NOT NULL REFERENCES runs (id) ON DELETE CASCADE,
	name text NOT NULL,
	data jsonb
);
CREATE INDEX events_run ON events (run, id);`,
}

// Migrate creates the schema, or brings it up to date. Replicas may do it at once.
func (s *Store) Migrate(ctx context.Context) error {
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock($1)", lockMigrate); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, "CREATE SCHEMA IF NOT EXISTS "+Schema+"; CREATE TABLE IF NOT EXISTS "+Schema+".migrations (number int PRIMARY KEY)"); err != nil {
		return err
	}
	var done int
	if err := tx.QueryRow(ctx, "SELECT coalesce(max(number), 0) FROM migrations").Scan(&done); err != nil {
		return err
	}
	if done > len(migrations) {
		return fmt.Errorf("the database is from a newer scheduler (%d, this one knows %d)", done, len(migrations))
	}
	for i := done; i < len(migrations); i++ {
		if _, err := tx.Exec(ctx, migrations[i]); err != nil {
			return fmt.Errorf("migration %d: %w", i+1, err)
		}
		if _, err := tx.Exec(ctx, "INSERT INTO migrations VALUES ($1)", i+1); err != nil {
			return err
		}
	}
	return tx.Commit(ctx)
}
