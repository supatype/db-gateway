package kafka

import (
	"encoding/binary"
	"fmt"
	"io"
	"net"

	"github.com/twmb/franz-go/pkg/kmsg"
)

// Correlation ids for the gateway's own requests on a fresh backend
// connection. The client never sees their answers.
const (
	backendApiVersionsID   int32 = 1
	backendSaslHandshakeID int32 = 2
	gatewayClientID              = "supatype-gateway"
)

// backendAnswer is the project's SaslAuthenticate answer: the whole frame to
// hand to the client, and its error code.
type backendAnswer struct {
	frame     []byte
	errorCode int16
}

// backendLogin logs in to a project's pg_topics listener for the client. It
// first checks that the listener offers every version the gateway already
// promised the client, then sends SaslHandshake and the client's
// SaslAuthenticate with the rewritten login, in the client's version and
// correlation id so the answer passes back unchanged.
func backendLogin(backend net.Conn, clientReq request, login plainLogin) (backendAnswer, error) {
	if err := checkBackendVersions(backend); err != nil {
		return backendAnswer{}, err
	}
	if err := backendHandshake(backend); err != nil {
		return backendAnswer{}, err
	}
	auth := kmsg.NewPtrSASLAuthenticateRequest()
	auth.SetVersion(clientReq.version)
	auth.SASLAuthBytes = login.encode()
	if err := writeAll(backend, encodeRequest(auth, clientReq.correlationID, clientReq.clientID)); err != nil {
		return backendAnswer{}, fmt.Errorf("send SaslAuthenticate: %w", err)
	}
	frame, err := readResponseFrame(backend)
	if err != nil {
		return backendAnswer{}, fmt.Errorf("read SaslAuthenticate answer: %w", err)
	}
	resp := kmsg.NewPtrSASLAuthenticateResponse()
	resp.SetVersion(clientReq.version)
	if err := decodeResponse(frame, clientReq.correlationID, resp); err != nil {
		return backendAnswer{}, err
	}
	sized := binary.BigEndian.AppendUint32(make([]byte, 0, 4+len(frame)), uint32(len(frame)))
	return backendAnswer{frame: append(sized, frame...), errorCode: resp.ErrorCode}, nil
}

// checkBackendVersions refuses a listener that offers less than the
// gateway's table, so a client never uses a version the project cannot read.
func checkBackendVersions(backend net.Conn) error {
	req := kmsg.NewPtrApiVersionsRequest()
	req.SetVersion(0)
	resp := kmsg.NewPtrApiVersionsResponse()
	resp.SetVersion(0)
	if err := roundTrip(backend, req, backendApiVersionsID, resp); err != nil {
		return err
	}
	if resp.ErrorCode != 0 {
		return fmt.Errorf("project ApiVersions answered error %d", resp.ErrorCode)
	}
	return coversGatewayVersions(resp.ApiKeys)
}

func coversGatewayVersions(backend []kmsg.ApiVersionsResponseApiKey) error {
	for _, want := range apiVersions {
		if want.ApiKey == keySaslHandshake {
			want = backendHandshakeRange
		}
		covered := false
		for _, got := range backend {
			if got.ApiKey == want.ApiKey && got.MinVersion <= want.MinVersion && got.MaxVersion >= want.MaxVersion {
				covered = true
				break
			}
		}
		if !covered {
			return fmt.Errorf("the project's listener does not offer API key %d v%d to v%d", want.ApiKey, want.MinVersion, want.MaxVersion)
		}
	}
	return nil
}

// backendHandshakeRange is the SaslHandshake the gateway itself sends the
// project. The gateway ends the client's handshake on its own, so the client
// may use any version in apiVersions while the project only needs this one.
var backendHandshakeRange = kmsg.ApiVersionsResponseApiKey{ApiKey: keySaslHandshake, MinVersion: 1, MaxVersion: 1}

func backendHandshake(backend net.Conn) error {
	req := kmsg.NewPtrSASLHandshakeRequest()
	req.SetVersion(backendHandshakeRange.MaxVersion)
	req.Mechanism = mechanismPlain
	resp := kmsg.NewPtrSASLHandshakeResponse()
	resp.SetVersion(backendHandshakeRange.MaxVersion)
	if err := roundTrip(backend, req, backendSaslHandshakeID, resp); err != nil {
		return err
	}
	if resp.ErrorCode != 0 {
		return fmt.Errorf("project SaslHandshake answered error %d", resp.ErrorCode)
	}
	return nil
}

func roundTrip(conn net.Conn, req kmsg.Request, correlationID int32, resp kmsg.Response) error {
	clientID := gatewayClientID
	if err := writeAll(conn, encodeRequest(req, correlationID, &clientID)); err != nil {
		return fmt.Errorf("send API key %d: %w", req.Key(), err)
	}
	frame, err := readResponseFrame(conn)
	if err != nil {
		return fmt.Errorf("read API key %d answer: %w", req.Key(), err)
	}
	return decodeResponse(frame, correlationID, resp)
}

// readResponseFrame reads one answer from the project before login. Nothing
// it sends then needs more than the pre-login limit.
func readResponseFrame(r io.Reader) ([]byte, error) {
	var prefix [4]byte
	if _, err := io.ReadFull(r, prefix[:]); err != nil {
		return nil, err
	}
	size := int32(binary.BigEndian.Uint32(prefix[:]))
	if size < 4 || size > preAuthFrameBytes {
		return nil, protocolError("an answer of %d bytes is outside 4 to %d bytes", size, preAuthFrameBytes)
	}
	frame := make([]byte, size)
	if _, err := io.ReadFull(r, frame); err != nil {
		return nil, err
	}
	return frame, nil
}
