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

// recyclePool 回收池, 减少临时对象, 回收复用 readerRes. sync.Pool is safe for
// concurrent use, so it is fine to share it process-wide.
var recyclePool = sync.Pool{
	New: func() interface{} { return &readerRes{} },
}

type readerRes struct {
	err error
	m   *messages.GlideMessage
}

// Recycle 回收当前对象, 一定要在用完后调用这个方法, 否则无法回收
func (r *readerRes) Recycle() {
	r.m = nil
	r.err = nil
	recyclePool.Put(r)
}

// MessageReader 表示一个从连接中(Connection)读取消息的读取者, 可以用于定义如何从连接中读取并解析消息.
type MessageReader interface {

	// Read 阻塞读取, 会阻塞当前协程
	Read(conn conn.Connection) (*messages.GlideMessage, error)

	// ReadCh 返回两个管道, 第一个用于读取内容, 第二个用于停止读取(close 它).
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
	// TODO 2021-12-3 校验数据包
	data, err := conn.Read()
	if err != nil {
		return nil, err
	}
	m := messages.NewEmptyMessage()
	err = d.codec.Decode(data, m)
	return m, err
}
