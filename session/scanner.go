package session

import "encoding/binary"

// backendKeyScanner observes the backend-to-client stream and calls onKey
// when it sees a PostgreSQL BackendKeyData ('K') message. It is an io.Writer
// placed beside the client connection with io.MultiWriter, so it never
// changes the bytes forwarded to the client.
type backendKeyScanner struct {
	onKey func(pid, secret uint32)
	buf   []byte
	dead  bool
}

func newBackendKeyScanner(onKey func(pid, secret uint32)) *backendKeyScanner {
	return &backendKeyScanner{onKey: onKey}
}

const maxBackendMessageBytes = 1 << 20

// Write parses complete PostgreSQL protocol messages from p. The backend
// stream starts directly at protocol messages because TLS ends at the
// gateway, so there is no SSL negotiation to skip.
func (s *backendKeyScanner) Write(p []byte) (int, error) {
	if s.dead {
		return len(p), nil
	}
	s.buf = append(s.buf, p...)
	for len(s.buf) >= 5 {
		msgType := s.buf[0]
		length := int(binary.BigEndian.Uint32(s.buf[1:5]))
		if length < 4 || length > maxBackendMessageBytes {
			s.dead = true
			s.buf = nil
			break
		}
		total := 1 + length
		if len(s.buf) < total {
			break
		}
		if msgType == 'K' && length == 12 {
			payload := s.buf[5:13]
			pid := binary.BigEndian.Uint32(payload[0:4])
			secret := binary.BigEndian.Uint32(payload[4:8])
			if s.onKey != nil {
				s.onKey(pid, secret)
			}
		}
		remaining := copy(s.buf, s.buf[total:])
		s.buf = s.buf[:remaining]
	}
	return len(p), nil
}
