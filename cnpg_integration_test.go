package gateway_test

import (
	"context"
	"crypto/tls"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

// TestCNPGIntegration exercises a real CNPG Postgres + Pooler through a running
// db-gateway. It is skipped unless the four DB_GATEWAY_IT_* variables are set.
func TestCNPGIntegration(t *testing.T) {
	sessionAddr := os.Getenv("DB_GATEWAY_IT_SESSION")
	txAddr := os.Getenv("DB_GATEWAY_IT_TRANSACTION")
	user := os.Getenv("DB_GATEWAY_IT_USER")
	password := os.Getenv("DB_GATEWAY_IT_PASSWORD")
	database := os.Getenv("DB_GATEWAY_IT_DATABASE")
	if sessionAddr == "" || txAddr == "" || user == "" || password == "" || database == "" {
		t.Skip("set DB_GATEWAY_IT_SESSION, DB_GATEWAY_IT_TRANSACTION, DB_GATEWAY_IT_USER, DB_GATEWAY_IT_PASSWORD and DB_GATEWAY_IT_DATABASE to run")
	}

	connect := func(t *testing.T, addr string) *pgx.Conn {
		t.Helper()
		host, port, ok := strings.Cut(addr, ":")
		if !ok {
			t.Fatalf("bad address %q", addr)
		}
		cfg, err := pgx.ParseConfig("")
		if err != nil {
			t.Fatal(err)
		}
		cfg.Host = host
		cfg.Port = mustPort(t, port)
		cfg.User = user
		cfg.Password = password
		cfg.Database = database
		cfg.TLSConfig = &tls.Config{InsecureSkipVerify: true}
		cfg.ConnectTimeout = 5 * time.Second
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		conn, err := pgx.ConnectConfig(ctx, cfg)
		if err != nil {
			t.Fatalf("connect %s: %v", addr, err)
		}
		t.Cleanup(func() { _ = conn.Close(context.Background()) })
		return conn
	}

	t.Run("session routes directly to Postgres and runs any SQL", func(t *testing.T) {
		conn := connect(t, sessionAddr)
		var currentUser, currentDB string
		if err := conn.QueryRow(context.Background(), "select current_user, current_database()").Scan(&currentUser, &currentDB); err != nil {
			t.Fatal(err)
		}
		if currentUser != "abc123_role" || currentDB != "abc123" {
			t.Fatalf("got user=%q db=%q", currentUser, currentDB)
		}
		statements := []string{
			"DROP SCHEMA IF EXISTS gateway_spike CASCADE",
			"CREATE SCHEMA gateway_spike",
			"CREATE TABLE gateway_spike.parent (id int primary key)",
			"CREATE TABLE gateway_spike.child (id int primary key, parent_id int references gateway_spike.parent(id))",
			"CREATE FUNCTION gateway_spike.noop() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$",
			"CREATE TRIGGER child_noop BEFORE INSERT ON gateway_spike.child FOR EACH ROW EXECUTE FUNCTION gateway_spike.noop()",
			"INSERT INTO gateway_spike.parent VALUES (1)",
			"INSERT INTO gateway_spike.child VALUES (1, 1)",
			"DROP SCHEMA gateway_spike CASCADE",
		}
		for _, stmt := range statements {
			if _, err := conn.Exec(context.Background(), stmt); err != nil {
				t.Fatalf("%s: %v", stmt, err)
			}
		}
	})

	t.Run("transaction routes through PgBouncer with prepared statements", func(t *testing.T) {
		conn := connect(t, txAddr)
		var got int
		if err := conn.QueryRow(context.Background(), "select $1::int + 1", 41).Scan(&got); err != nil {
			t.Fatal(err)
		}
		if got != 42 {
			t.Fatalf("got %d, want 42", got)
		}
		var currentUser string
		if err := conn.QueryRow(context.Background(), "select current_user").Scan(&currentUser); err != nil {
			t.Fatal(err)
		}
		if currentUser != "abc123_role" {
			t.Fatalf("current_user got %q", currentUser)
		}
	})

	t.Run("cancel request reaches the backend in session and transaction mode", func(t *testing.T) {
		for name, addr := range map[string]string{"session": sessionAddr, "transaction": txAddr} {
			t.Run(name, func(t *testing.T) {
				conn := connect(t, addr)
				ctx, cancel := context.WithTimeout(context.Background(), 800*time.Millisecond)
				defer cancel()
				start := time.Now()
				_, err := conn.Exec(ctx, "select pg_sleep(30)")
				elapsed := time.Since(start)
				if err == nil {
					t.Fatal("pg_sleep(30) unexpectedly completed")
				}
				if elapsed > 5*time.Second {
					t.Fatalf("cancel did not stop the query in time: %s (%v)", elapsed, err)
				}
				msg := strings.ToLower(err.Error())
				if !strings.Contains(msg, "57014") && !strings.Contains(msg, "cancel") && !strings.Contains(msg, "timeout") && !strings.Contains(msg, "deadline") {
					t.Fatalf("unexpected cancel error: %v", err)
				}
			})
		}
	})

	t.Run("gateway refuses a reserved role and a mismatched database", func(t *testing.T) {
		host, port, _ := strings.Cut(sessionAddr, ":")
		testCases := []struct {
			name     string
			user     string
			database string
			want     string
		}{
			{"reserved role", "supatype_admin.abc123", "abc123", "not permitted"},
			{"wrong database", user, "postgres", "database does not match"},
		}
		for _, tc := range testCases {
			t.Run(tc.name, func(t *testing.T) {
				cfg, _ := pgx.ParseConfig("")
				cfg.Host = host
				cfg.Port = mustPort(t, port)
				cfg.User = tc.user
				cfg.Password = password
				cfg.Database = tc.database
				cfg.TLSConfig = &tls.Config{InsecureSkipVerify: true}
				cfg.ConnectTimeout = 5 * time.Second
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				conn, err := pgx.ConnectConfig(ctx, cfg)
				if err == nil {
					_ = conn.Close(context.Background())
					t.Fatal("expected connection to be refused")
				}
				if !strings.Contains(err.Error(), tc.want) {
					t.Fatalf("error got %v, want %q", err, tc.want)
				}
			})
		}
	})
}

func mustPort(t *testing.T, raw string) uint16 {
	t.Helper()
	var port int
	for _, c := range raw {
		if c < '0' || c > '9' {
			t.Fatalf("bad port %q", raw)
		}
		port = port*10 + int(c-'0')
	}
	if port <= 0 || port > 65535 {
		t.Fatalf("bad port %q", raw)
	}
	return uint16(port)
}
