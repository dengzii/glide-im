package rpc

import (
	"context"
	"github.com/smallnest/rpcx/client"
)

// RoundRobinSelector selects discovered servers in rotation.
// It must not be used concurrently without external synchronization.
type RoundRobinSelector struct {
	servers []string
	i       int
}

func NewRoundRobinSelector() client.Selector {
	return &RoundRobinSelector{servers: []string{}}
}

func (s *RoundRobinSelector) Select(ctx context.Context, servicePath, serviceMethod string, args interface{}) string {
	return s.SelectNext()
}

func (s *RoundRobinSelector) SelectNext() string {
	ss := s.servers
	if len(ss) == 0 {
		return ""
	}
	i := s.i
	i = i % len(ss)
	s.i = i + 1
	return ss[i]
}

// UpdateServer replaces the server list used by subsequent selections.
func (s *RoundRobinSelector) UpdateServer(servers map[string]string) {
	ss := make([]string, 0, len(servers))
	for k := range servers {
		ss = append(ss, k)
	}

	s.servers = ss
}
