package connector

import (
	"testing"

	"go.mau.fi/whatsmeow/types/events"
)

// The call node tap already reports calls, so upstream's notice would log each one twice.
func TestWAFBCallLeftToCallTap(t *testing.T) {
	m := &MetaClient{Main: &MetaConnector{Config: Config{CallBridging: true}}}
	if !m.handleWAFBCall(&events.FBCallEvent{EventType: "missed"}) {
		t.Fatal("event not acknowledged")
	}
}
