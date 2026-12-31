package connector

import (
	"context"
	"testing"

	"maunium.net/go/mautrix/bridgev2/simplevent"

	"go.mau.fi/mautrix-meta/pkg/messagix/table"
	"go.mau.fi/mautrix-meta/pkg/metaid"
)

// A group Meta says we're no longer subscribed to must keep its room: deleting it can't be undone.
func TestLeftGroupRowDoesNotDeleteRoom(t *testing.T) {
	const reason = "viewer_not_subscribed"
	m := &MetaClient{Main: &MetaConnector{}, LoginMeta: &metaid.UserLoginMetadata{}}
	queue := m.parseTable(context.Background(), &table.LSTable{
		LSDeleteThenInsertThread: []*table.LSDeleteThenInsertThread{{ThreadKey: 1, ThreadType: table.GROUP_THREAD, CannotReplyReason: reason}},
		LSUpdateOrInsertThread:   []*table.LSUpdateOrInsertThread{{ThreadKey: 2, ThreadType: table.GROUP_THREAD, CannotReplyReason: reason}},
	})
	for _, evt := range queue {
		if _, ok := evt.(*simplevent.ChatDelete); ok {
			t.Fatal("left group queued a room deletion")
		}
	}
}
