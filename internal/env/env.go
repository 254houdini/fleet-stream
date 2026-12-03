// Package env reads service configuration from environment variables, collecting every problem so a
// service can exit at startup with one message that names all of them.
package env

import (
	"bufio"
	"errors"
	"fmt"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

// LoadDotEnv reads KEY=VALUE lines from path into the process environment. Variables that are
// already set are not overridden, so the real environment always wins. A missing file is not an
// error: in a container, configuration comes from the environment alone.
func LoadDotEnv(path string) error {
	f, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer f.Close()

	sc := bufio.NewScanner(f)
	for n := 1; sc.Scan(); n++ {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		key, value, ok := strings.Cut(line, "=")
		if !ok {
			return fmt.Errorf("%s:%d: expected KEY=VALUE", path, n)
		}
		key = strings.TrimSpace(key)
		value = strings.TrimSpace(value)
		if len(value) >= 2 && (value[0] == '"' || value[0] == '\'') && value[len(value)-1] == value[0] {
			value = value[1 : len(value)-1]
		}
		if _, set := os.LookupEnv(key); !set {
			if err := os.Setenv(key, value); err != nil {
				return err
			}
		}
	}
	return sc.Err()
}

// Reader collects missing and invalid variables while a service reads its configuration.
type Reader struct {
	problems []string
}

// String returns a required variable.
func (r *Reader) String(name string) string {
	v := os.Getenv(name)
	if v == "" {
		r.problems = append(r.problems, name+" is required")
	}
	return v
}

// StringOr returns an optional variable, or def when it is unset or empty.
func (r *Reader) StringOr(name, def string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return def
}

// List returns a required comma-separated variable as a slice.
func (r *Reader) List(name string) []string {
	var out []string
	for _, s := range strings.Split(r.String(name), ",") {
		if s = strings.TrimSpace(s); s != "" {
			out = append(out, s)
		}
	}
	return out
}

// Int returns an optional integer variable, or def when it is unset.
func (r *Reader) Int(name string, def int) int {
	return parse(r, name, def, strconv.Atoi)
}

// Float returns an optional float variable, or def when it is unset.
func (r *Reader) Float(name string, def float64) float64 {
	return parse(r, name, def, func(s string) (float64, error) { return strconv.ParseFloat(s, 64) })
}

// Duration returns an optional duration variable (for example "250ms" or "3m"), or def when it is unset.
func (r *Reader) Duration(name string, def time.Duration) time.Duration {
	return parse(r, name, def, time.ParseDuration)
}

func parse[T any](r *Reader, name string, def T, fn func(string) (T, error)) T {
	s := os.Getenv(name)
	if s == "" {
		return def
	}
	v, err := fn(s)
	if err != nil {
		r.problems = append(r.problems, fmt.Sprintf("%s=%q is invalid: %v", name, s, err))
		return def
	}
	return v
}

// PostgresURL builds a connection string from the POSTGRES_* variables.
func (r *Reader) PostgresURL() string {
	u := url.URL{
		Scheme:   "postgres",
		User:     url.UserPassword(r.String("POSTGRES_USER"), r.String("POSTGRES_PASSWORD")),
		Host:     r.StringOr("POSTGRES_HOST", "localhost") + ":" + r.StringOr("POSTGRES_PORT", "5432"),
		Path:     "/" + r.String("POSTGRES_DB"),
		RawQuery: "sslmode=disable",
	}
	return u.String()
}

// Err returns every problem found so far, or nil.
func (r *Reader) Err() error {
	if len(r.problems) == 0 {
		return nil
	}
	return errors.New("configuration: " + strings.Join(r.problems, "; "))
}
