package kafka

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"sync"

	"github.com/supatype/db-gateway/metrics"
)

// proxySession forwards a logged-in client to its project. Requests are
// read frame by frame so that an oversized frame or a second login never
// reaches the project; answers are copied as they come.
type proxySession struct {
	tenantID string
	client   net.Conn
	backend  net.Conn
	maxFrame int
	metrics  *metrics.GatewayMetrics
}

func (s *proxySession) BranchID() string { return s.tenantID }

// ServeSQLSession runs until either side closes or ctx ends.
func (s *proxySession) ServeSQLSession(ctx context.Context) error {
	var closeOnce sync.Once
	closeBoth := func() {
		closeOnce.Do(func() {
			_ = s.client.Close()
			_ = s.backend.Close()
		})
	}
	defer closeBoth()

	errs := make(chan error, 2)
	go func() {
		n, err := forwardRequests(s.backend, s.client, s.maxFrame)
		s.metrics.RecordBytesForwarded(ctx, metrics.DirectionClientToBackend, n)
		errs <- err
	}()
	go func() {
		n, err := io.Copy(s.client, s.backend)
		s.metrics.RecordBytesForwarded(ctx, metrics.DirectionBackendToClient, n)
		errs <- err
	}()

	var first error
	select {
	case first = <-errs:
	case <-ctx.Done():
		first = ctx.Err()
	}
	closeBoth()
	<-errs
	if first == nil || errors.Is(first, io.EOF) || errors.Is(first, net.ErrClosed) {
		return nil
	}
	return first
}

// forwardRequests copies whole request frames from client to backend. It
// refuses a frame outside the size limit before reading its body, and any
// SaslHandshake or SaslAuthenticate: the connection is bound to the tenant it
// logged in as, and a second login must not pick another.
func forwardRequests(backend io.Writer, client io.Reader, maxFrame int) (int64, error) {
	var total int64
	for {
		size, err := readFrameLength(client, maxFrame)
		if err != nil {
			return total, err
		}
		head := make([]byte, 4+requestHeaderFixedBytes)
		binary.BigEndian.PutUint32(head, uint32(size))
		if _, err := io.ReadFull(client, head[4:]); err != nil {
			return total, err
		}
		key := int16(binary.BigEndian.Uint16(head[4:]))
		if key == keySaslHandshake || key == keySaslAuthenticate {
			return total, protocolError("API key %d after authentication", key)
		}
		if _, err := backend.Write(head); err != nil {
			return total, err
		}
		n, err := io.CopyN(backend, client, int64(size-requestHeaderFixedBytes))
		total += int64(len(head)) + n
		if err != nil {
			return total, err
		}
	}
}
