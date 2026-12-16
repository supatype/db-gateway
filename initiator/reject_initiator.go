package initiator

import (
	"context"
	"net"

	"github.com/supatype/db-gateway/internal/routing"
	"github.com/supatype/db-gateway/session"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5/pgproto3"
)

type RejectInitiator struct{}

func NewRejectInitiator() *RejectInitiator {
	return &RejectInitiator{}
}

func (r *RejectInitiator) InitSession(_ context.Context, _ string, _ routing.Endpoint, conn net.Conn) (session.Session, error) {
	inbound := pgproto3.NewBackend(conn, conn)
	inbound.Send(&pgproto3.ErrorResponse{
		Severity: "FATAL",
		Code:     pgerrcode.SQLServerRejectedEstablishmentOfSQLConnection,
		Message:  "Supatype database gateway rejected the connection.",
	})
	return session.NoopSession(), inbound.Flush()
}
