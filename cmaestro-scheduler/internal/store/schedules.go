package store

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/cactus-platform/cmaestro-scheduler/internal/cactus"
)

// Next computes when a schedule fires after a time. The zero time means never.
type Next func(schedule, timezone string, after time.Time) (time.Time, error)

// Reader returns every trigger, and the projects that it knows nothing about.
type Reader func(context.Context) (list []cactus.Trigger, skipped []uuid.UUID, err error)

// Sync replaces the schedules by those that read returns. One replica at a time does
// it, reading included, so that an older list never undoes a newer one. New ones
// fire from now on; the others go on as they were. Without the list nothing changes.
func (s *Store) Sync(ctx context.Context, read Reader, next Next) (warnings []error, err error) {
	err = pgx.BeginFunc(ctx, s.Pool, func(tx pgx.Tx) error {
		var mine bool
		if err := tx.QueryRow(ctx, "SELECT pg_try_advisory_xact_lock($1)", lockSync).Scan(&mine); err != nil || !mine {
			return err
		}
		list, skipped, err := read(ctx)
		if err != nil {
			return err
		}
		now := s.now()
		ids := []string{} // not nil: that is NULL, which equals nothing
		for _, t := range list {
			at, err := next(t.Schedule, t.Timezone, now)
			if err != nil || at.IsZero() {
				warnings = append(warnings, fmt.Errorf("%s of %s/%s never fires: %q %s: %v", t.Function, t.Project, t.Environment, t.Schedule, t.Timezone, err))
				continue
			}
			policy, err := json.Marshal(t.Policy)
			if err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, `INSERT INTO schedules (id, project, environment, function, schedule, timezone, policy, next_at)
				VALUES ($1, $2, $3, $4, $5, $6, $7, $8) ON CONFLICT (id) DO UPDATE SET policy = excluded.policy`,
				t.ID, t.Project, t.Environment, t.Function, t.Schedule, t.Timezone, policy, at); err != nil {
				return err
			}
			ids = append(ids, t.ID)
		}
		keep := append([]uuid.UUID{}, skipped...)
		_, err = tx.Exec(ctx, "DELETE FROM schedules WHERE NOT (id = ANY ($1)) AND NOT (project = ANY ($2))", ids, keep)
		return err
	})
	return warnings, err
}

type schedule struct {
	ID, Environment, Function, Schedule, Timezone string
	Project                                       uuid.UUID
	Policy                                        cactus.Policy
	NextAt                                        time.Time
}

// Fire creates the Runs of the schedules that are due. After a downtime, a schedule
// fires once, for the last time it missed. While its previous Run goes on, a tick is
// left out.
func (s *Store) Fire(ctx context.Context, next Next) error {
	return pgx.BeginFunc(ctx, s.Pool, func(tx pgx.Tx) error {
		now := s.now()
		rows, err := tx.Query(ctx, `SELECT id, environment, function, schedule, timezone, project, policy, next_at FROM schedules
			WHERE next_at <= $1 ORDER BY next_at LIMIT 100 FOR UPDATE SKIP LOCKED`, now)
		if err != nil {
			return err
		}
		due, err := pgx.CollectRows(rows, pgx.RowToStructByPos[schedule])
		if err != nil {
			return err
		}
		for _, d := range due {
			tick, following := d.NextAt, time.Time{}
			for {
				if following, err = next(d.Schedule, d.Timezone, tick); err != nil {
					return err
				}
				if following.IsZero() || following.After(now) {
					break
				}
				tick = following
			}
			var open bool
			if err := tx.QueryRow(ctx, "SELECT EXISTS (SELECT FROM runs WHERE trigger = $1 AND state IN ('waiting', 'running'))", d.ID).Scan(&open); err != nil {
				return err
			}
			if !open {
				id, err := uuid.NewV7()
				if err != nil {
					return err
				}
				if err := s.create(ctx, tx, Run{
					ID: id, Project: d.Project, Environment: d.Environment, Kind: KindCron, Function: d.Function, Trigger: d.ID, ScheduledAt: &tick, Policy: d.Policy,
				}, 0); err != nil {
					return err
				}
			}
			if following.IsZero() {
				_, err = tx.Exec(ctx, "DELETE FROM schedules WHERE id = $1", d.ID)
			} else {
				_, err = tx.Exec(ctx, "UPDATE schedules SET next_at = $2 WHERE id = $1", d.ID, following)
			}
			if err != nil {
				return err
			}
		}
		return nil
	})
}
