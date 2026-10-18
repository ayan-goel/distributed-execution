//go:build integration

package main

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"net"
	"strings"
	"testing"
	"time"

	pb "dispatch.local/dispatch/gen/dispatch/worker/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/dynamicpb"
)

func serverBridgePeerMatches(ctx context.Context, expected [32]byte) bool {
	remote, ok := peer.FromContext(ctx)
	if !ok {
		return false
	}
	identity, ok := remote.AuthInfo.(credentials.TLSInfo)
	return ok && identity.State.Version >= tls.VersionTLS13 && len(identity.State.VerifiedChains) > 0 && len(identity.State.PeerCertificates) > 0 && identity.State.PeerCertificates[0] != nil && sha256.Sum256(identity.State.PeerCertificates[0].Raw) == expected
}

func newServerProcessBridge(t *testing.T, p *vmServerProcess, pki workerPKI, after func(context.Context, string, proto.Message, proto.Message) error) string {
	t.Helper()
	connection, err := grpc.NewClient(p.worker, grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{MinVersion: tls.VersionTLS13, RootCAs: pki.roots, Certificates: []tls.Certificate{pki.client}})), grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(4<<20), grpc.MaxCallSendMsgSize(4<<20)))
	if err != nil {
		t.Fatal("cannot configure actual server bridge", err)
	}
	t.Cleanup(func() { _ = connection.Close() })
	certificate, err := tls.LoadX509KeyPair(pki.serverCert, pki.serverKey)
	if err != nil {
		t.Fatal("cannot configure bridge server identity")
	}
	expected := sha256.Sum256(pki.client.Certificate[0])
	service := pb.File_dispatch_worker_v1_worker_proto.Services().ByName("WorkerService")
	forward := func(ctx context.Context, request any, info *grpc.UnaryServerInfo, _ grpc.UnaryHandler) (any, error) {
		// INVARIANT: this bridge must never delegate its fixed backend credential
		// for a different caller, even if that caller has another CA-valid leaf.
		if !serverBridgePeerMatches(ctx, expected) {
			return nil, status.Error(codes.Unauthenticated, "bridge worker identity mismatch")
		}
		method := service.Methods().ByName(protoreflect.Name(strings.TrimPrefix(info.FullMethod, "/"+string(service.FullName())+"/")))
		message, ok := request.(proto.Message)
		if method == nil || !ok {
			return nil, status.Error(codes.Unimplemented, "unknown worker bridge method")
		}
		// Use the generated method descriptor rather than duplicating handlers.
		// The actual child validates and mutates state; this hop forwards protobufs.
		response := dynamicpb.NewMessage(method.Output())
		if err := connection.Invoke(ctx, info.FullMethod, message, response); err != nil {
			return nil, err
		}
		if after != nil {
			if err := after(ctx, info.FullMethod, message, response); err != nil {
				return nil, err
			}
		}
		return response, nil
	}
	server := grpc.NewServer(grpc.Creds(credentials.NewTLS(&tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{certificate}, ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: pki.roots})), grpc.MaxRecvMsgSize(4<<20), grpc.MaxSendMsgSize(4<<20), grpc.MaxHeaderListSize(16<<10), grpc.MaxConcurrentStreams(64), grpc.ConnectionTimeout(5*time.Second), grpc.UnaryInterceptor(forward))
	pb.RegisterWorkerServiceServer(server, &pb.UnimplementedWorkerServiceServer{})
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() { _ = server.Serve(listener); close(done) }()
	t.Cleanup(func() { server.Stop(); <-done })
	return listener.Addr().String()
}
