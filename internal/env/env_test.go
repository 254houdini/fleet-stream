package env

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestReader(t *testing.T) {
	t.Setenv("ENV_TEST_STR", "hello")
	t.Setenv("ENV_TEST_LIST", "a:1, b:2,,")
	t.Setenv("ENV_TEST_DUR", "250ms")
	t.Setenv("ENV_TEST_BAD_INT", "ten")

	var r Reader
	if got := r.String("ENV_TEST_STR"); got != "hello" {
		t.Errorf("String = %q", got)
	}
	if got := r.List("ENV_TEST_LIST"); strings.Join(got, "|") != "a:1|b:2" {
		t.Errorf("List = %q", got)
	}
	if got := r.Duration("ENV_TEST_DUR", time.Second); got != 250*time.Millisecond {
		t.Errorf("Duration = %v", got)
	}
	if got := r.Int("ENV_TEST_UNSET_INT", 7); got != 7 {
		t.Errorf("Int default = %v", got)
	}
	if err := r.Err(); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	r.String("ENV_TEST_MISSING")
	r.Int("ENV_TEST_BAD_INT", 1)
	err := r.Err()
	if err == nil || !strings.Contains(err.Error(), "ENV_TEST_MISSING is required") || !strings.Contains(err.Error(), "ENV_TEST_BAD_INT") {
		t.Errorf("Err = %v, want both problems listed", err)
	}
}

func TestLoadDotEnv(t *testing.T) {
	path := filepath.Join(t.TempDir(), ".env")
	content := "# comment\n\nENV_DOT_A=from-file\nENV_DOT_B = 'quoted value'\nENV_DOT_C=x=y\n"
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("ENV_DOT_A", "from-env") // the real environment must win
	for _, k := range []string{"ENV_DOT_B", "ENV_DOT_C"} {
		os.Unsetenv(k)
		t.Cleanup(func() { os.Unsetenv(k) })
	}

	if err := LoadDotEnv(path); err != nil {
		t.Fatal(err)
	}
	for k, want := range map[string]string{"ENV_DOT_A": "from-env", "ENV_DOT_B": "quoted value", "ENV_DOT_C": "x=y"} {
		if got := os.Getenv(k); got != want {
			t.Errorf("%s = %q, want %q", k, got, want)
		}
	}
	if err := LoadDotEnv(filepath.Join(t.TempDir(), "missing")); err != nil {
		t.Errorf("missing file: %v", err)
	}
}

func TestPostgresURLEscapesPassword(t *testing.T) {
	t.Setenv("POSTGRES_USER", "fleet")
	t.Setenv("POSTGRES_PASSWORD", "p@ss/word?")
	t.Setenv("POSTGRES_DB", "fleet")
	var r Reader
	got := r.PostgresURL()
	if want := "postgres://fleet:p%40ss%2Fword%3F@localhost:5432/fleet?sslmode=disable"; got != want {
		t.Errorf("PostgresURL = %q, want %q", got, want)
	}
}
