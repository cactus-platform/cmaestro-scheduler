// Package config reads the settings of the scheduler from its environment.
package config

import (
	"errors"
	"fmt"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

// Config is what a scheduler needs to know.
type Config struct {
	Addr string // to listen on
	// API is the address of the Cactus API. Token is the secret that both sides show
	// each other. It is for them alone.
	API   string
	Token string
	SQL   SQL
	// Workers is how many Runs one replica executes at a time, and PerProject how many
	// of one project all replicas do together.
	Workers    int
	PerProject int
	Poll       time.Duration // how often the triggers are read
	Keep       time.Duration // how long finished Runs stay
}

// SQL is the database server that the API uses too. The scheduler has a schema of
// its own there.
type SQL struct {
	Host, User, Password, Database string
	Port                           int
}

// MinToken is the length of the shortest token accepted.
const MinToken = 24

// FromEnv reads the environment.
func FromEnv() (Config, error) {
	var errs []error
	need := func(name string) string {
		v := strings.TrimSpace(os.Getenv(name))
		if v == "" {
			errs = append(errs, fmt.Errorf("set %s", name))
		}
		return v
	}
	number := func(name string, fallback int) int {
		v := os.Getenv(name)
		if v == "" {
			return fallback
		}
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 {
			errs = append(errs, fmt.Errorf("%s: %q is not a positive number", name, v))
		}
		return n
	}
	duration := func(name string, fallback time.Duration) time.Duration {
		v := os.Getenv(name)
		if v == "" {
			return fallback
		}
		d, err := time.ParseDuration(v)
		if err != nil || d <= 0 {
			errs = append(errs, fmt.Errorf("%s: %q is not a duration such as 15s", name, v))
		}
		return d
	}
	c := Config{
		Addr:  ":" + strconv.Itoa(number("PORT", 8081)),
		API:   strings.TrimRight(need("CMAESTRO_API_URL"), "/"),
		Token: need("CMAESTRO_SCHEDULER_TOKEN"),
		SQL: SQL{
			Host: need("CMAESTRO_SQL_ENDPOINT"), User: need("CMAESTRO_SQL_USER"), Password: os.Getenv("CMAESTRO_SQL_PASSWD"),
			Database: need("CMAESTRO_SQL_DATABASE"), Port: number("CMAESTRO_SQL_PORT", 5432),
		},
		Workers: number("SCHEDULER_WORKERS", 128), PerProject: number("SCHEDULER_PER_PROJECT", 32),
		Poll: duration("SCHEDULER_POLL", 15*time.Second), Keep: duration("SCHEDULER_KEEP", 30*24*time.Hour),
	}
	if u, err := url.Parse(c.API); c.API != "" && (err != nil || u.Host == "" || u.Scheme != "http" && u.Scheme != "https") {
		errs = append(errs, errors.New("CMAESTRO_API_URL must be an address such as http://cactus-api:8080"))
	}
	if c.Token != "" && len(c.Token) < MinToken {
		errs = append(errs, fmt.Errorf("CMAESTRO_SCHEDULER_TOKEN needs at least %d characters", MinToken))
	}
	return c, errors.Join(errs...)
}
