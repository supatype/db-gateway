// Package routing maps a gateway username and database to the right Supatype
// Cloud project environment backend. It is the only place that turns
// client-supplied text into a Kubernetes service address.
package routing

import (
	"context"
	"fmt"
	"regexp"
	"strings"
)

// Endpoint is which listener accepted the connection.
type Endpoint string

const (
	// EndpointSession is the direct Postgres session listener (port 5432).
	EndpointSession Endpoint = "session"
	// EndpointTransaction is the CNPG PgBouncer transaction listener (port 6432).
	EndpointTransaction Endpoint = "transaction"
)

// Route is a validated tenant destination.
type Route struct {
	TenantID  string
	Namespace string
	Database  string
	Role      string
	Address   string
}

// ClientError is a refusal that is safe to show the client as a PostgreSQL
// FATAL error. It never contains backend addresses or credentials.
type ClientError struct {
	Code    string
	Message string
}

func (e *ClientError) Error() string { return e.Message }

func clientError(code, format string, args ...any) error {
	return &ClientError{Code: code, Message: fmt.Sprintf(format, args...)}
}

// Router resolves a startup (endpoint, user, database) to a backend.
type Router interface {
	Resolve(ctx context.Context, endpoint Endpoint, user, database string) (Route, error)
}

// tenantIDPattern matches cloud env-naming.ts splitTenantId: a project ref,
// optionally followed by -staging or -preview.
var tenantIDPattern = regexp.MustCompile(`^([a-z][a-z0-9]{1,62})(?:-(staging|preview))?$`)

// reservedRoles are internal logins that must never be reachable through the
// gateway, even if a password is known. Patterns mirror pg_guard's reserved
// role list plus CNPG's pooler and Supatype's service logins.
var reservedRoles = map[string]struct{}{
	"supatype_admin":             {},
	"postgres":                   {},
	"pgbouncer":                  {},
	"cnpg_pooler_pgbouncer":      {},
	"supatype_sql_editor":        {},
	"authenticator":              {},
	"supatype_auth_admin":        {},
	"supatype_storage_admin":     {},
	"supatype_realtime_admin":    {},
	"supatype_replication_admin": {},
	"supatype_read_only_user":    {},
	"supatype_mcp_data":          {},
	"anon":                       {},
	"authenticated":              {},
	"service_role":               {},
	"dashboard_user":             {},
	"pg_monitor":                 {},
}

var reservedPrefixes = []string{
	"pg_",
	"service_role",
	"authenticator",
	"authenticated",
	"anon",
	"supatype_mcp_data",
}

// IsReservedRole reports whether name is an internal role the gateway must
// refuse before dialling.
func IsReservedRole(name string) bool {
	lower := strings.ToLower(name)
	if _, ok := reservedRoles[lower]; ok {
		return true
	}
	for _, prefix := range reservedPrefixes {
		if strings.HasPrefix(lower, prefix) {
			return true
		}
	}
	return false
}

// RolePrefix is the SQL-safe role and database prefix for a tenant id:
// ref for production, ref_stg for staging, ref_preview for preview.
func RolePrefix(tenantID string) (string, error) {
	m := tenantIDPattern.FindStringSubmatch(tenantID)
	if m == nil {
		return "", clientError("28000", "invalid tenant id")
	}
	switch m[2] {
	case "":
		return m[1], nil
	case "staging":
		return m[1] + "_stg", nil
	case "preview":
		return m[1] + "_preview", nil
	default:
		return "", clientError("28000", "invalid tenant id")
	}
}

// SplitLogin parses <rolePrefix>_role.<tenantId>. The role part must be the
// exact customer role for that tenant; a bare username or another role shape
// is refused.
func SplitLogin(user string) (role, tenantID string, err error) {
	dot := strings.LastIndexByte(user, '.')
	if dot <= 0 || dot == len(user)-1 {
		return "", "", clientError("28000", "username must be <role>.<tenant>")
	}
	role = user[:dot]
	tenantID = user[dot+1:]
	if IsReservedRole(role) {
		return "", "", clientError("28000", "role is not permitted through the gateway")
	}
	return role, tenantID, nil
}

// SupatypeRouter is the stateless Design B router.
type SupatypeRouter struct {
	NamespacePrefix string
	SessionHost     string
	SessionPort     int
	TransactionHost string
	TransactionPort int
	DomainSuffix    string
}

// NewSupatypeRouter returns the production defaults.
func NewSupatypeRouter() *SupatypeRouter {
	return &SupatypeRouter{
		NamespacePrefix: "project-",
		SessionHost:     "postgres",
		SessionPort:     5432,
		TransactionHost: "pgbouncer",
		TransactionPort: 6432,
		DomainSuffix:    "svc.cluster.local",
	}
}

// Resolve validates the login and database and returns the environment backend.
func (r *SupatypeRouter) Resolve(_ context.Context, endpoint Endpoint, user, database string) (Route, error) {
	role, tenantID, err := SplitLogin(user)
	if err != nil {
		return Route{}, err
	}
	prefix, err := RolePrefix(tenantID)
	if err != nil {
		return Route{}, err
	}
	expectedRole := prefix + "_role"
	if role != expectedRole {
		return Route{}, clientError("28000", "username does not match this tenant")
	}
	if IsReservedRole(role) {
		return Route{}, clientError("28000", "role is not permitted through the gateway")
	}
	if database != prefix {
		return Route{}, clientError("28000", "database does not match this tenant")
	}

	namespace := r.NamespacePrefix + tenantID
	host, port := r.SessionHost, r.SessionPort
	if endpoint == EndpointTransaction {
		host, port = r.TransactionHost, r.TransactionPort
	}
	address := fmt.Sprintf("%s.%s.%s:%d", host, namespace, r.DomainSuffix, port)
	return Route{
		TenantID:  tenantID,
		Namespace: namespace,
		Database:  prefix,
		Role:      expectedRole,
		Address:   address,
	}, nil
}
