package kafka

import (
	"testing"

	"github.com/twmb/franz-go/pkg/kmsg"
)

// librdkafka before 2.11.1 (most kcat builds) treats a broker whose
// SaslHandshake range starts above v0 as not speaking SASL at all, so the
// gateway's ApiVersions answer must start the range at v0.
func TestSaslHandshakeRangeStartsAtV0(t *testing.T) {
	abc := startFakeListener(t, "abc123")
	g := startGateway(t, abc)
	c := dialClient(t, g)
	req := kmsg.NewPtrApiVersionsRequest()
	req.SetVersion(3)
	req.ClientSoftwareName = "test"
	req.ClientSoftwareVersion = "1"
	resp := kmsg.NewPtrApiVersionsResponse()
	c.roundTrip(req, resp)
	for _, k := range resp.ApiKeys {
		if k.ApiKey == keySaslHandshake {
			if k.MinVersion != 0 || k.MaxVersion != 1 {
				t.Fatalf("SaslHandshake offered v%d to v%d, want v0 to v1", k.MinVersion, k.MaxVersion)
			}
			return
		}
	}
	t.Fatal("SaslHandshake is not in the ApiVersions answer")
}

// The gateway logs in to the project with SaslHandshake v1 whatever the
// client used, so a listener that offers v1 only (pg_topics 0.1.3, in
// supatype/postgres 20.5.0) still serves every client.
func TestListenerOfferingHandshakeV1OnlyIsAccepted(t *testing.T) {
	abc := startFakeListener(t, "abc123")
	abc.versions = withHandshakeRange(1, 1)
	g := startGateway(t, abc)
	c := dialClient(t, g)
	if resp := c.login(plain("abc123_role.abc123", goodPassword)); resp.ErrorCode != 0 {
		t.Fatalf("login answered error %d, want 0", resp.ErrorCode)
	}
	if got := abc.loginsSeen(); len(got) != 1 {
		t.Fatalf("the listener saw %d logins, want 1", len(got))
	}
}

// A listener without SaslHandshake v1 cannot take the gateway's own login.
func TestListenerWithoutHandshakeV1IsRefused(t *testing.T) {
	abc := startFakeListener(t, "abc123")
	abc.versions = withHandshakeRange(0, 0)
	g := startGateway(t, abc)
	c := dialClient(t, g)
	resp := c.login(plain("abc123_role.abc123", goodPassword))
	if resp.ErrorCode != errSaslAuthenticationFailed {
		t.Fatalf("error %d, want %d", resp.ErrorCode, errSaslAuthenticationFailed)
	}
	c.expectClosed()
	if got := abc.loginsSeen(); len(got) != 0 {
		t.Fatalf("the gateway logged in to a listener without SaslHandshake v1: %q", got)
	}
}

func withHandshakeRange(minVersion, maxVersion int16) []kmsg.ApiVersionsResponseApiKey {
	versions := append([]kmsg.ApiVersionsResponseApiKey(nil), apiVersions...)
	for i := range versions {
		if versions[i].ApiKey == keySaslHandshake {
			versions[i].MinVersion = minVersion
			versions[i].MaxVersion = maxVersion
		}
	}
	return versions
}
