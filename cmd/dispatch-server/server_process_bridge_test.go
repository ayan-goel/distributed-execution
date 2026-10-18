//go:build integration

package main

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"testing"

	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/peer"
)

func TestServerBridgeRequiresVerifiedPinnedClientLeaf(t *testing.T) {
	leaf := &x509.Certificate{Raw: []byte("enrolled fixture client")}
	expected := sha256.Sum256(leaf.Raw)
	valid := tls.ConnectionState{Version: tls.VersionTLS13, PeerCertificates: []*x509.Certificate{leaf}, VerifiedChains: [][]*x509.Certificate{{leaf}}}
	ctx := func(state tls.ConnectionState) context.Context {
		return peer.NewContext(context.Background(), &peer.Peer{AuthInfo: credentials.TLSInfo{State: state}})
	}
	if !serverBridgePeerMatches(ctx(valid), expected) {
		t.Fatal("verified enrolled leaf rejected")
	}
	if serverBridgePeerMatches(context.Background(), expected) {
		t.Fatal("missing TLS peer gained backend identity")
	}
	for _, modify := range []func(*tls.ConnectionState){
		func(s *tls.ConnectionState) { s.VerifiedChains = nil },
		func(s *tls.ConnectionState) { s.PeerCertificates = nil },
		func(s *tls.ConnectionState) { s.PeerCertificates = []*x509.Certificate{nil} },
		func(s *tls.ConnectionState) { s.Version = tls.VersionTLS12 },
		func(s *tls.ConnectionState) {
			s.PeerCertificates = []*x509.Certificate{{Raw: []byte("another CA-valid client")}}
		},
	} {
		state := valid
		modify(&state)
		if serverBridgePeerMatches(ctx(state), expected) {
			t.Fatal("unverified or foreign peer gained the fixed backend credential")
		}
	}
}
