package api

import (
	"context"
	"fmt"
	"net"
	"runtime"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
)

// TestServerStopDuringStartLeavesNoListener proves that a Stop called while
// Start is in progress never returns with the listener still accepting
// connections. Before the listener lifecycle was serialized, Stop could run
// between net.Listen and the publication of the listener, return, and the
// concurrent Start then kept serving on the port.
func TestServerStopDuringStartLeavesNoListener(t *testing.T) {
	const iterations = 128
	for i := 0; i < iterations; i++ {
		ln, errListen := net.Listen("tcp", "127.0.0.1:0")
		if errListen != nil {
			t.Fatalf("failed to listen: %v", errListen)
		}
		port := ln.Addr().(*net.TCPAddr).Port
		if errClose := ln.Close(); errClose != nil {
			t.Fatalf("failed to close probe listener: %v", errClose)
		}
		addr := fmt.Sprintf("127.0.0.1:%d", port)
		srv := NewServer(&config.Config{Host: "127.0.0.1", Port: port}, nil, nil, "")

		startDone := make(chan error, 1)
		go func() { startDone <- srv.Start() }()

		connected := false
		startExited := false
		var startErr error
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			conn, errDial := net.DialTimeout("tcp", addr, 50*time.Millisecond)
			if errDial == nil {
				_ = conn.Close()
				connected = true
				break
			}
			select {
			case startErr = <-startDone:
				startExited = true
			default:
			}
			if startExited {
				break
			}
			runtime.Gosched()
		}
		if !connected && !startExited {
			t.Fatalf("iteration %d: server never accepted connections and Start did not return", i)
		}

		stopCtx, cancelStop := context.WithTimeout(context.Background(), 2*time.Second)
		errStop := srv.Stop(stopCtx)
		cancelStop()
		if errStop != nil {
			t.Fatalf("iteration %d: server.Stop error = %v, want nil", i, errStop)
		}

		if conn, errDial := net.DialTimeout("tcp", addr, 200*time.Millisecond); errDial == nil {
			_ = conn.Close()
			_ = srv.Stop(context.Background())
			t.Fatalf("iteration %d: dial succeeded after Stop returned", i)
		}

		if !startExited {
			select {
			case startErr = <-startDone:
			case <-time.After(2 * time.Second):
				t.Fatalf("iteration %d: server.Start did not return", i)
			}
		}
		if startErr != nil && startErr.Error() != "failed to start HTTP server: server stopped" {
			t.Fatalf("iteration %d: server.Start error = %v", i, startErr)
		}
	}
}
