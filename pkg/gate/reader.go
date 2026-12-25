package gate

import (
	"sync"

	"github.com/glide-im/glide/pkg/conn"
	"github.com/glide-im/glide/pkg/logger"
	"github.com/glide-im/glide/pkg/messages"
)

// stdReader is the default reader captured by clients created through the public
// constructors. It is only read at construction time, never by running clients,
// so swapping it cannot race with active connections.
var stdReader MessageReader = newDefaultReader(messages.DefaultCodec)

// SetMessageReader sets the default reader used by subsequently created clients.
//
// Deprecated: prefer injecting a reader via Options.Reader. Clients already
// running keep the reader they were constructed with.
func SetMessageReader(s MessageReader) {
	if s != nil {
		stdReader = s
	}
}

// recyclePool reuses readerRes values to reduce allocations on the read path.
// A result must be recycled only after its consumer has finished using it.
var recyclePool = sync.Pool{
	New: func() interface{} { return &readerRes{} },
}

type readerRes struct {
	err error
	m   *messages.GlideMessage
}

// Recycle clears the result and returns it to the pool. The caller must not use
// the result or its message after calling Recycle.
func (r *readerRes) Recycle() {
	r.m = nil
	r.err = nil
	recyclePool.Put(r)
}

// MessageReader reads and decodes transport messages from a Connection.
type MessageReader interface {
	// Read blocks until a message is available or the connection returns an error.
	Read(conn conn.Connection) (*messages.GlideMessage, error)

	// ReadCh starts asynchronous reads. The first channel yields results and the
	// second signals the reader to stop when closed. Each result must be recycled
	// after use; callers must not recycle the same result more than once.
	ReadCh(conn conn.Connection) (<-chan *readerRes, chan<- interface{})
}

// defaultReader decodes messages using an injected codec.
type defaultReader struct {
	codec messages.Codec
}

func newDefaultReader(codec messages.Codec) *defaultReader {
	return &defaultReader{codec: codec}
}

func (d *defaultReader) ReadCh(conn conn.Connection) (<-chan *readerRes, chan<- interface{}) {
	c := make(chan *readerRes, 5)
	done := make(chan interface{})

	go func() {
		defer func() {
			e := recover()
			if e != nil {
				logger.E("error on runRead msg from connection %v", e)
			}
		}()
		defer close(c)
		for {
			select {
			case <-done:
				return
			default:
			}
			m, err := d.Read(conn)
			res := recyclePool.Get().(*readerRes)
			if err != nil {
				res.err = err
			} else {
				res.m = m
			}
			// Select on done so the reader never blocks forever if the consumer
			// has already stopped (previously a full buffer leaked this goroutine).
			select {
			case c <- res:
			case <-done:
				res.Recycle()
				return
			}
			if err != nil && !messages.IsDecodeError(err) {
				return
			}
		}
	}()
	return c, done
}

func (d *defaultReader) Read(conn conn.Connection) (*messages.GlideMessage, error) {
	// TODO: Validate the decoded envelope before dispatching it to handlers.
	data, err := conn.Read()
	if err != nil {
		return nil, err
	}
	m := messages.NewEmptyMessage()
	err = d.codec.Decode(data, m)
	return m, err
}
