// Package kafka routes Kafka clients at kafka.<tenantDomain> to their
// project's pg_topics listener.
//
// A client logs in with SASL PLAIN as <rolePrefix>_role.<tenantId>. The
// gateway answers ApiVersions and SaslHandshake itself, takes the tenant from
// the PLAIN user name in SaslAuthenticate, and only then dials the project. It
// logs in there as <rolePrefix>_role with the client's password, hands the
// answer back to the client, and from then on forwards bytes, checking only
// the frame size and that no request tries to authenticate again.
package kafka

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"strings"

	"github.com/twmb/franz-go/pkg/kmsg"
)

// Kafka API keys the gateway reads itself.
const (
	keyApiVersions      int16 = 18
	keySaslHandshake    int16 = 17
	keySaslAuthenticate int16 = 36
)

// Kafka error codes the gateway sends.
const (
	errUnsupportedVersion       int16 = 35
	errUnsupportedSaslMechanism int16 = 33
	errSaslAuthenticationFailed int16 = 58
)

const (
	mechanismPlain = "PLAIN"
	// requestHeaderFixedBytes is a request's api key, api version and
	// correlation id, which every request header starts with.
	requestHeaderFixedBytes = 8
)

// apiVersions is what pg_topics 0.1.2 offers (core/src/versions.rs), with
// SaslHandshake from v0 as pg_topics 0.1.4 offers it: librdkafka before
// 2.11.1 will not log in to a broker whose range starts above v0. The
// gateway answers ApiVersions before it knows the project, so it cannot ask
// the project's listener; it checks after login that the listener offers at
// least this much, and refuses the connection if it does not. SaslHandshake
// is the exception: the gateway ends the client's handshake itself, so the
// listener needs only backendHandshakeRange (backend.go).
var apiVersions = []kmsg.ApiVersionsResponseApiKey{
	{ApiKey: 18, MinVersion: 0, MaxVersion: 3}, // ApiVersions
	{ApiKey: 17, MinVersion: 0, MaxVersion: 1}, // SaslHandshake
	{ApiKey: 36, MinVersion: 0, MaxVersion: 2}, // SaslAuthenticate
	{ApiKey: 3, MinVersion: 0, MaxVersion: 12}, // Metadata
	{ApiKey: 0, MinVersion: 3, MaxVersion: 9},  // Produce
	{ApiKey: 1, MinVersion: 4, MaxVersion: 12}, // Fetch
	{ApiKey: 2, MinVersion: 1, MaxVersion: 7},  // ListOffsets
	{ApiKey: 10, MinVersion: 0, MaxVersion: 4}, // FindCoordinator
	{ApiKey: 11, MinVersion: 0, MaxVersion: 9}, // JoinGroup
	{ApiKey: 14, MinVersion: 0, MaxVersion: 5}, // SyncGroup
	{ApiKey: 12, MinVersion: 0, MaxVersion: 4}, // Heartbeat
	{ApiKey: 13, MinVersion: 0, MaxVersion: 5}, // LeaveGroup
	{ApiKey: 8, MinVersion: 2, MaxVersion: 8},  // OffsetCommit
	{ApiKey: 9, MinVersion: 1, MaxVersion: 8},  // OffsetFetch
	{ApiKey: 22, MinVersion: 0, MaxVersion: 4}, // InitProducerId
	{ApiKey: 19, MinVersion: 2, MaxVersion: 7}, // CreateTopics
	{ApiKey: 20, MinVersion: 1, MaxVersion: 5}, // DeleteTopics
	{ApiKey: 32, MinVersion: 1, MaxVersion: 4}, // DescribeConfigs
	{ApiKey: 33, MinVersion: 0, MaxVersion: 2}, // AlterConfigs
	{ApiKey: 44, MinVersion: 0, MaxVersion: 1}, // IncrementalAlterConfigs
	{ApiKey: 42, MinVersion: 0, MaxVersion: 2}, // DeleteGroups
	{ApiKey: 60, MinVersion: 0, MaxVersion: 1}, // DescribeCluster
	{ApiKey: 16, MinVersion: 0, MaxVersion: 4}, // ListGroups
	{ApiKey: 15, MinVersion: 0, MaxVersion: 5}, // DescribeGroups
}

// versionRange is the advertised range for key, if the gateway offers it.
func versionRange(key int16) (kmsg.ApiVersionsResponseApiKey, bool) {
	for _, v := range apiVersions {
		if v.ApiKey == key {
			return v, true
		}
	}
	return kmsg.ApiVersionsResponseApiKey{}, false
}

func offered(key, version int16) bool {
	v, ok := versionRange(key)
	return ok && version >= v.MinVersion && version <= v.MaxVersion
}

// ErrProtocol is a client frame the gateway refuses. The connection closes
// without an answer, as a Kafka broker does with a frame it cannot read.
var ErrProtocol = errors.New("kafka protocol error")

func protocolError(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrProtocol, fmt.Sprintf(format, args...))
}

// readFrameLength reads a frame's 4-byte size and refuses one outside
// [requestHeaderFixedBytes, limit] before any of the body is read.
func readFrameLength(r io.Reader, limit int) (int, error) {
	var prefix [4]byte
	if _, err := io.ReadFull(r, prefix[:]); err != nil {
		return 0, err
	}
	size := int32(binary.BigEndian.Uint32(prefix[:]))
	if size < requestHeaderFixedBytes || int64(size) > int64(limit) {
		return 0, protocolError("a frame of %d bytes is outside 8 to %d bytes", size, limit)
	}
	return int(size), nil
}

// readFrame reads one whole size-prefixed frame and returns its body.
func readFrame(r io.Reader, limit int) ([]byte, error) {
	size, err := readFrameLength(r, limit)
	if err != nil {
		return nil, err
	}
	frame := make([]byte, size)
	if _, err := io.ReadFull(r, frame); err != nil {
		return nil, err
	}
	return frame, nil
}

// request is a parsed request header and the body after it.
type request struct {
	key           int16
	version       int16
	correlationID int32
	clientID      *string
	body          []byte
}

// parseRequest reads the request header (v1, or v2 for a flexible version)
// for one of the keys the gateway reads itself.
func parseRequest(frame []byte) (request, error) {
	if len(frame) < requestHeaderFixedBytes+2 {
		return request{}, protocolError("a request of %d bytes is too short", len(frame))
	}
	req := request{
		key:           int16(binary.BigEndian.Uint16(frame[0:])),
		version:       int16(binary.BigEndian.Uint16(frame[2:])),
		correlationID: int32(binary.BigEndian.Uint32(frame[4:])),
	}
	rest := frame[requestHeaderFixedBytes:]
	idLen := int16(binary.BigEndian.Uint16(rest))
	rest = rest[2:]
	if idLen >= 0 {
		if int(idLen) > len(rest) {
			return request{}, protocolError("the client id runs past the frame")
		}
		id := string(rest[:idLen])
		req.clientID = &id
		rest = rest[idLen:]
	} else if idLen != -1 {
		return request{}, protocolError("a client id length of %d is not valid", idLen)
	}
	if flexibleRequest(req.key, req.version) {
		var err error
		if rest, err = skipTaggedFields(rest); err != nil {
			return request{}, err
		}
	}
	req.body = rest
	return req, nil
}

// flexibleRequest reports whether key at version uses the v2 request header.
// ApiVersions is flexible from v3 like any other request: only its response
// header stays v0.
func flexibleRequest(key, version int16) bool {
	r := kmsg.RequestForKey(key)
	if r == nil {
		return false
	}
	r.SetVersion(version)
	return r.IsFlexible()
}

func skipTaggedFields(b []byte) ([]byte, error) {
	count, n := binary.Uvarint(b)
	if n <= 0 {
		return nil, protocolError("tagged fields are cut short")
	}
	b = b[n:]
	for i := uint64(0); i < count; i++ {
		if _, n = binary.Uvarint(b); n <= 0 {
			return nil, protocolError("a tag is cut short")
		}
		b = b[n:]
		size, n := binary.Uvarint(b)
		if n <= 0 || size > uint64(len(b)-n) {
			return nil, protocolError("a tagged field runs past the frame")
		}
		b = b[n+int(size):]
	}
	return b, nil
}

// encodeRequest writes a size-prefixed request with a v1 or v2 header.
func encodeRequest(req kmsg.Request, correlationID int32, clientID *string) []byte {
	out := make([]byte, 4, 64)
	out = binary.BigEndian.AppendUint16(out, uint16(req.Key()))
	out = binary.BigEndian.AppendUint16(out, uint16(req.GetVersion()))
	out = binary.BigEndian.AppendUint32(out, uint32(correlationID))
	if clientID == nil {
		out = binary.BigEndian.AppendUint16(out, 0xffff)
	} else {
		out = binary.BigEndian.AppendUint16(out, uint16(len(*clientID)))
		out = append(out, *clientID...)
	}
	if req.IsFlexible() {
		out = append(out, 0)
	}
	out = req.AppendTo(out)
	binary.BigEndian.PutUint32(out, uint32(len(out)-4))
	return out
}

// encodeResponse writes a size-prefixed response. Flexible responses carry a
// tagged-field byte in their header, except ApiVersions (KIP-511).
func encodeResponse(resp kmsg.Response, correlationID int32) []byte {
	out := make([]byte, 4, 256)
	out = binary.BigEndian.AppendUint32(out, uint32(correlationID))
	if resp.IsFlexible() && resp.Key() != keyApiVersions {
		out = append(out, 0)
	}
	out = resp.AppendTo(out)
	binary.BigEndian.PutUint32(out, uint32(len(out)-4))
	return out
}

// decodeResponse checks a response frame's correlation id and decodes it
// into resp, which must already carry the request's version.
func decodeResponse(frame []byte, correlationID int32, resp kmsg.Response) error {
	if len(frame) < 4 {
		return protocolError("a response of %d bytes is too short", len(frame))
	}
	if got := int32(binary.BigEndian.Uint32(frame)); got != correlationID {
		return protocolError("a response has correlation id %d, want %d", got, correlationID)
	}
	body := frame[4:]
	if resp.IsFlexible() && resp.Key() != keyApiVersions {
		var err error
		if body, err = skipTaggedFields(body); err != nil {
			return err
		}
	}
	return resp.ReadFrom(body)
}

// plainLogin is a SASL PLAIN message (RFC 4616).
type plainLogin struct {
	user     string
	password string
}

// parsePlain reads authzid NUL authcid NUL password. pg_topics accepts an
// authzid only when it is empty or equal to the user, so the gateway refuses
// anything else rather than forward an identity it did not route on.
func parsePlain(b []byte) (plainLogin, error) {
	parts := strings.Split(string(b), "\x00")
	if len(parts) != 3 {
		return plainLogin{}, errors.New("the PLAIN message does not have three parts")
	}
	authzid, user, password := parts[0], parts[1], parts[2]
	if user == "" {
		return plainLogin{}, errors.New("the PLAIN message has no user")
	}
	if authzid != "" && authzid != user {
		return plainLogin{}, errors.New("the PLAIN message has an authzid that is not the user")
	}
	return plainLogin{user: user, password: password}, nil
}

// encode writes a PLAIN message with an empty authzid.
func (l plainLogin) encode() []byte {
	out := make([]byte, 0, 2+len(l.user)+len(l.password))
	out = append(out, 0)
	out = append(out, l.user...)
	out = append(out, 0)
	return append(out, l.password...)
}
