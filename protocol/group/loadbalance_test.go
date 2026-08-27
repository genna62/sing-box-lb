package group

import (
	"context"
	"errors"
	"net"
	"testing"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/adapter/outbound"
	"github.com/sagernet/sing-box/common/urltest"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
	"github.com/stretchr/testify/require"
)

type testOutbound struct {
	outbound.Adapter
}

func newTestOutbound(tag string) *testOutbound {
	return &testOutbound{
		Adapter: outbound.NewAdapter("test", tag, []string{N.NetworkTCP, N.NetworkUDP}, nil),
	}
}

func (o *testOutbound) DialContext(context.Context, string, M.Socksaddr) (net.Conn, error) {
	return nil, errors.New("not used by this test")
}

func (o *testOutbound) ListenPacket(context.Context, M.Socksaddr) (net.PacketConn, error) {
	return nil, errors.New("not used by this test")
}

func newLoadBalanceTestGroup() *LoadBalanceTestGroup {
	return &LoadBalanceTestGroup{
		history:  urltest.NewHistoryStorage(),
		failures: make(map[string]uint8),
	}
}

func TestLoadBalanceHealthRequiresThreeConsecutiveFailures(t *testing.T) {
	group := newLoadBalanceTestGroup()
	group.recordURLTestSuccess("proxy-a", 42)

	require.False(t, group.recordURLTestFailure("proxy-a"))
	require.NotNil(t, group.history.LoadURLTestHistory("proxy-a"))
	require.Equal(t, uint8(1), group.failureCount("proxy-a"))

	require.False(t, group.recordURLTestFailure("proxy-a"))
	require.NotNil(t, group.history.LoadURLTestHistory("proxy-a"))
	require.Equal(t, uint8(2), group.failureCount("proxy-a"))

	require.True(t, group.recordURLTestFailure("proxy-a"))
	require.Nil(t, group.history.LoadURLTestHistory("proxy-a"))
	require.Equal(t, uint8(3), group.failureCount("proxy-a"))
}

func TestLoadBalanceHealthSuccessResetsFailureCountAndRestoresHistory(t *testing.T) {
	group := newLoadBalanceTestGroup()
	group.recordURLTestFailure("proxy-a")
	group.recordURLTestFailure("proxy-a")
	group.recordURLTestSuccess("proxy-a", 17)

	history := group.history.LoadURLTestHistory("proxy-a")
	require.NotNil(t, history)
	require.Equal(t, uint16(17), history.Delay)
	require.Zero(t, group.failureCount("proxy-a"))
}

func TestLoadBalanceHealthTracksFailuresIndependently(t *testing.T) {
	group := newLoadBalanceTestGroup()
	group.recordURLTestSuccess("proxy-a", 1)
	group.recordURLTestSuccess("proxy-b", 1)

	group.recordURLTestFailure("proxy-a")
	group.recordURLTestFailure("proxy-a")

	require.Equal(t, uint8(2), group.failureCount("proxy-a"))
	require.Zero(t, group.failureCount("proxy-b"))
	require.NotNil(t, group.history.LoadURLTestHistory("proxy-b"))
}

func TestLoadBalanceHealthFailureCountDoesNotWrap(t *testing.T) {
	group := newLoadBalanceTestGroup()
	group.recordURLTestSuccess("proxy-a", 1)
	require.False(t, group.recordURLTestFailure("proxy-a"))
	require.False(t, group.recordURLTestFailure("proxy-a"))

	for range 256 {
		require.True(t, group.recordURLTestFailure("proxy-a"))
	}

	require.Equal(t, uint8(255), group.failureCount("proxy-a"))
	require.Nil(t, group.history.LoadURLTestHistory("proxy-a"))
}

func TestRoundRobinPreservesOrderForHealthyMembers(t *testing.T) {
	group := newLoadBalanceTestGroup()
	first := newTestOutbound("proxy-a")
	second := newTestOutbound("proxy-b")
	group.recordURLTestSuccess(first.Tag(), 1)
	group.recordURLTestSuccess(second.Tag(), 1)

	balancer := &roundRobinBalancer{
		outbounds: []adapter.Outbound{first, second},
		history:   group.history,
		fallback:  first,
	}
	require.Same(t, first, balancer.Select(nil))
	require.Same(t, second, balancer.Select(nil))
	require.Same(t, first, balancer.Select(nil))
}

func TestRoundRobinSkipsOnlyThresholdFailedMembersAndUsesFallback(t *testing.T) {
	group := newLoadBalanceTestGroup()
	first := newTestOutbound("proxy-a")
	second := newTestOutbound("proxy-b")
	fallback := newTestOutbound("fallback")
	group.recordURLTestSuccess(first.Tag(), 1)
	group.recordURLTestSuccess(second.Tag(), 1)

	balancer := &roundRobinBalancer{
		outbounds: []adapter.Outbound{first, second},
		history:   group.history,
		fallback:  fallback,
	}
	for range 3 {
		group.recordURLTestFailure(first.Tag())
	}
	require.Same(t, second, balancer.Select(nil))
	for range 3 {
		group.recordURLTestFailure(second.Tag())
	}
	require.Same(t, fallback, balancer.Select(nil))
}
