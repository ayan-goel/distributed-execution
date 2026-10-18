// Command proxy forwards a private disposable VM socket to its local Docker daemon.
package main

import (
	"context"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"syscall"
	"time"
)

func main() {
	if len(os.Args) != 2 || serve(os.Args[1]) != nil {
		// Proxy errors may include container configuration or workload bytes.
		// Never print the underlying error or a forwarded URL/body.
		fmt.Fprintln(os.Stderr, "private runtime fixture unavailable")
		os.Exit(1)
	}
}

func serve(root string) error {
	if runtime.GOOS != "linux" || os.Geteuid() != 0 || !regexp.MustCompile(`^/tmp/dispatch-sweep\.[a-zA-Z0-9]+$`).MatchString(root) {
		return os.ErrPermission
	}
	meta, err := os.Lstat(root)
	if err != nil {
		return err
	}
	owner, ok := meta.Sys().(*syscall.Stat_t)
	canonical, err := filepath.EvalSymlinks(root)
	if err != nil || canonical != root || !meta.IsDir() || meta.Mode().Perm() != 0700 || !ok || owner.Uid != 0 {
		return os.ErrPermission
	}
	// Only the newly owned root may expose this Unix socket. Never remove an
	// existing path to make binding succeed or offer Docker over a TCP listener.
	socket := filepath.Join(root, "runtime.sock")
	listener, err := net.Listen("unix", socket)
	if err != nil {
		return err
	}
	defer listener.Close()
	if err := os.Chmod(socket, 0600); err != nil {
		return err
	}
	transport := &http.Transport{
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return (&net.Dialer{Timeout: 5 * time.Second}).DialContext(ctx, "unix", "/var/run/docker.sock")
		}, DisableCompression: true, ResponseHeaderTimeout: 10 * time.Second,
	}
	defer transport.CloseIdleConnections()
	proxy := httputil.NewSingleHostReverseProxy(&url.URL{Scheme: "http", Host: "docker"})
	proxy.Transport = transport
	proxy.ErrorLog = log.New(io.Discard, "", 0)
	proxy.ErrorHandler = func(w http.ResponseWriter, _ *http.Request, _ error) { w.WriteHeader(http.StatusServiceUnavailable) }
	handler, err := configureRuntimeFaults(proxy, root)
	if err != nil {
		return err
	}
	server := &http.Server{Handler: handler, ReadHeaderTimeout: 5 * time.Second, MaxHeaderBytes: 64 << 10, ErrorLog: log.New(io.Discard, "", 0)}
	// Readiness follows binding and permissions. The root is exclusive; stale
	// evidence must fail startup instead of authorizing a second proxy process.
	ready, err := os.OpenFile(filepath.Join(root, "runtime-proxy-ready"), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	if err := ready.Close(); err != nil {
		return err
	}
	return server.Serve(listener)
}
