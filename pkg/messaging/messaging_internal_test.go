package messaging

import (
	"testing"

	"github.com/glide-im/glide/pkg/gate"
	"github.com/glide-im/glide/pkg/messages"
)

func TestInternalActionsExecuteSynchronously(t *testing.T) {
	impl, err := NewDefaultImpl(&Options{MaxMessageConcurrency: 1})
	if err != nil {
		t.Fatal(err)
	}
	called := false
	impl.AddHandler(NewActionHandler(messages.ActionInternalOnline, func(*gate.Info, *messages.GlideMessage) error {
		called = true
		return nil
	}))

	err = impl.Handle(
		&gate.Info{ID: gate.NewID2("user")},
		messages.NewMessage(0, messages.ActionInternalOnline, nil),
	)
	if err != nil {
		t.Fatal(err)
	}
	if !called {
		t.Fatal("internal action was still queued to the concurrent worker pool")
	}
}
