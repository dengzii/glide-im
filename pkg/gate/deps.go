package gate

import "github.com/glide-im/glide/pkg/messages"

// deps bundles the injectable collaborators of the gateway and its clients.
// Injecting these (instead of reading package globals at run time) makes the
// core flows unit-testable with deterministic mocks and a fake clock.
type deps struct {
	// reader decodes inbound messages from a connection.
	reader MessageReader
	// codec encodes outbound messages.
	codec messages.Codec
	// clock drives heartbeat timers and credential expiry.
	clock Clock
	// tempID generates temporary connection IDs.
	tempID func(gateID string) (ID, error)
}

// defaultDeps returns the production collaborators.
func defaultDeps() deps {
	return deps{
		reader: stdReader,
		codec:  messages.DefaultCodec,
		clock:  realClock{},
		tempID: GenTempID,
	}
}

// withDefaults fills nil fields of d with production defaults.
func (d deps) withDefaults() deps {
	def := defaultDeps()
	if d.reader == nil {
		d.reader = def.reader
	}
	if d.codec == nil {
		d.codec = def.codec
	}
	if d.clock == nil {
		d.clock = def.clock
	}
	if d.tempID == nil {
		d.tempID = def.tempID
	}
	return d
}
