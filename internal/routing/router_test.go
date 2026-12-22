package routing

import (
	"context"
	"errors"
	"testing"
)

func TestSupatypeRouter(t *testing.T) {
	router := NewSupatypeRouter()
	ctx := context.Background()

	tests := []struct {
		name     string
		endpoint Endpoint
		user     string
		database string
		want     Route
	}{
		{
			name:     "production session",
			endpoint: EndpointSession,
			user:     "abc123_role.abc123",
			database: "abc123",
			want: Route{
				TenantID:  "abc123",
				Namespace: "project-abc123",
				Database:  "abc123",
				Role:      "abc123_role",
				Address:   "postgres.project-abc123.svc.cluster.local:5432",
			},
		},
		{
			name:     "production transaction",
			endpoint: EndpointTransaction,
			user:     "abc123_role.abc123",
			database: "abc123",
			want: Route{
				TenantID:  "abc123",
				Namespace: "project-abc123",
				Database:  "abc123",
				Role:      "abc123_role",
				Address:   "pgbouncer.project-abc123.svc.cluster.local:6432",
			},
		},
		{
			name:     "staging transaction",
			endpoint: EndpointTransaction,
			user:     "abc123_stg_role.abc123-staging",
			database: "abc123_stg",
			want: Route{
				TenantID:  "abc123-staging",
				Namespace: "project-abc123-staging",
				Database:  "abc123_stg",
				Role:      "abc123_stg_role",
				Address:   "pgbouncer.project-abc123-staging.svc.cluster.local:6432",
			},
		},
		{
			name:     "preview session",
			endpoint: EndpointSession,
			user:     "abc123_preview_role.abc123-preview",
			database: "abc123_preview",
			want: Route{
				TenantID:  "abc123-preview",
				Namespace: "project-abc123-preview",
				Database:  "abc123_preview",
				Role:      "abc123_preview_role",
				Address:   "postgres.project-abc123-preview.svc.cluster.local:5432",
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := router.Resolve(ctx, tc.endpoint, tc.user, tc.database)
			if err != nil {
				t.Fatalf("Resolve: %v", err)
			}
			if got != tc.want {
				t.Fatalf("got %+v, want %+v", got, tc.want)
			}
		})
	}
}

func TestSupatypeRouterRefusesBadLogins(t *testing.T) {
	router := NewSupatypeRouter()
	ctx := context.Background()
	cases := []struct {
		name     string
		user     string
		database string
		code     string
	}{
		{"reserved admin", "supatype_admin.abc123", "abc123", "28000"},
		{"reserved postgres", "postgres.abc123", "abc123", "28000"},
		{"reserved sql editor", "supatype_sql_editor.abc123", "abc123", "28000"},
		{"role missing suffix", "abc123_role", "abc123", "28000"},
		{"wrong role", "abc123_owner.abc123", "abc123", "28000"},
		{"wrong staging role", "abc123_role.abc123-staging", "abc123_stg", "28000"},
		{"uppercase tenant", "abc123_role.ABC123", "abc123", "28000"},
		{"wrong database", "abc123_role.abc123", "other", "28000"},
		{"staging with production database", "abc123_stg_role.abc123-staging", "abc123", "28000"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := router.Resolve(ctx, EndpointSession, tc.user, tc.database)
			if err == nil {
				t.Fatal("expected refusal")
			}
			var clientErr *ClientError
			if !errors.As(err, &clientErr) {
				t.Fatalf("expected *ClientError, got %T: %v", err, err)
			}
			if clientErr.Code != tc.code {
				t.Fatalf("code got %q, want %q", clientErr.Code, tc.code)
			}
			if clientErr.Message == "" {
				t.Fatal("empty client message")
			}
		})
	}
}

func TestIsReservedRole(t *testing.T) {
	for _, name := range []string{"supatype_admin", "pg_monitor", "pg_read_all_data", "service_role", "authenticator", "anon", "authenticated", "supatype_mcp_data_x", "cnpg_pooler_pgbouncer"} {
		if !IsReservedRole(name) {
			t.Errorf("%q should be reserved", name)
		}
	}
	for _, name := range []string{"abc123_role", "abc123_stg_role", "my_app_user"} {
		if IsReservedRole(name) {
			t.Errorf("%q should not be reserved", name)
		}
	}
}

func TestSupatypeRouterKafka(t *testing.T) {
	router := NewSupatypeRouter()
	ctx := context.Background()
	got, err := router.Resolve(ctx, EndpointKafka, "abc123_stg_role.abc123-staging", "")
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	want := Route{
		TenantID:  "abc123-staging",
		Namespace: "project-abc123-staging",
		Database:  "abc123_stg",
		Role:      "abc123_stg_role",
		Address:   "postgres.project-abc123-staging.svc.cluster.local:9092",
	}
	if got != want {
		t.Fatalf("got %+v, want %+v", got, want)
	}
	for _, user := range []string{"supatype_admin.abc123", "abc123_role", "def456_role.abc123", "abc123_role.ABC123"} {
		if _, err := router.Resolve(ctx, EndpointKafka, user, ""); err == nil {
			t.Fatalf("%s was routed", user)
		}
	}
}
