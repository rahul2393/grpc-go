package session

import (
	"context"
	"net"
	"sync"

	"google.golang.org/grpc"
)

// ServeSession takes an accepted physical bidi stream and serves the provided grpc.Server over it.
// It wraps the stream into a net.Conn and feeds it to the grpc.Server.
func ServeSession(stream grpc.ServerStream, innerServer *grpc.Server) error {
	_, cancel := context.WithCancel(stream.Context())
	
	// Re-use the streamConnAdapter from session_client.go
	adapter := newStreamConnAdapter(stream, cancel)
	
	l := &singleConnListener{
		conn:    adapter,
		acceptC: make(chan net.Conn, 1),
	}
	l.acceptC <- adapter
	
	// When the connection closes, we close the listener so Serve unblocks.
	go func() {
		<-adapter.closeCh
		l.Close()
	}()
	
	return innerServer.Serve(l)
}

type singleConnListener struct {
	conn    net.Conn
	acceptC chan net.Conn
	once    sync.Once
}

func (s *singleConnListener) Accept() (net.Conn, error) {
	c, ok := <-s.acceptC
	if !ok {
		return nil, net.ErrClosed
	}
	return c, nil
}

func (s *singleConnListener) Close() error {
	s.once.Do(func() {
		close(s.acceptC)
	})
	return nil
}

func (s *singleConnListener) Addr() net.Addr {
	return addr{} // addr is defined in session_client.go
}
