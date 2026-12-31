package dgw

import (
	"net/url"
	"testing"
)

func TestConnURLKeepsExtraQuery(t *testing.T) {
	for _, webParity := range []bool{false, true} {
		s := &Socket{SocketOptions: SocketOptions{
			WSURL:      "wss://example.invalid/ws",
			WebParity:  webParity,
			ExtraQuery: url.Values{"x-dgw-app-useUnifiedStream": {"true"}},
		}}
		u, err := url.Parse(s.getConnURL())
		if err != nil {
			t.Fatal(err)
		}
		if u.Query().Get("x-dgw-app-useUnifiedStream") != "true" {
			t.Errorf("web parity %v: extra query lost: %s", webParity, u.RawQuery)
		}
	}
}
