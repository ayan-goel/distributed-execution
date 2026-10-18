package workerapi

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"math/big"
	"net"
	"strings"
	"testing"
	"time"

	pb "dispatch.local/dispatch/gen/dispatch/worker/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func TestWorkerServerRejectsAmbiguousObservers(t *testing.T) {
	if _, err := NewServer(nil, tls.Certificate{}, nil, nil, nil, nil); err == nil || !strings.Contains(err.Error(), "at most one") {
		t.Fatal("ambiguous observer configuration was accepted", err)
	}
}

func testCA(t *testing.T) (tls.Certificate, *x509.CertPool) {
	t.Helper()
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{SerialNumber: big.NewInt(1), NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour), IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign}
	der, err := x509.CreateCertificate(rand.Reader, template, template, pub, key)
	if err != nil {
		t.Fatal(err)
	}
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(leaf)
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key, Leaf: leaf}, pool
}

func TestNestedInventoryAndRenewalCannotImpersonateHosts(t *testing.T) {
	session := &pb.WorkerSession{WorkerId: "host", SessionId: "current"}
	for _, request := range []any{
		&pb.HeartbeatRequest{Session: session, Inventory: []*pb.ExecutionInventory{{Authority: &pb.AttemptAuthority{WorkerId: "other"}}}},
		&pb.RenewLeasesRequest{Session: session, Attempts: []*pb.AttemptAuthority{{WorkerId: "other", SessionId: "current"}}},
		&pb.RenewLeasesRequest{Session: session, Attempts: []*pb.AttemptAuthority{{WorkerId: "host", SessionId: "old"}}},
	} {
		if err := bindWorker(request, "host"); status.Code(err) != codes.PermissionDenied {
			t.Fatalf("nested identity not bound: %T: %v", request, err)
		}
	}
	cleanup := &pb.HeartbeatRequest{Session: session, Inventory: []*pb.ExecutionInventory{{Authority: &pb.AttemptAuthority{WorkerId: "host", SessionId: "old"}}}}
	if err := bindWorker(cleanup, "host"); err != nil {
		t.Fatal("old local inventory must remain visible for cleanup", err)
	}
}

func testLeaf(t *testing.T, ca tls.Certificate, usage x509.ExtKeyUsage) tls.Certificate {
	t.Helper()
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 120))
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{SerialNumber: serial, NotBefore: time.Now().Add(-time.Minute), NotAfter: time.Now().Add(30 * time.Minute), KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{usage}, IPAddresses: []net.IP{net.ParseIP("127.0.0.1")}}
	der, err := x509.CreateCertificate(rand.Reader, template, ca.Leaf, pub, ca.PrivateKey)
	if err != nil {
		t.Fatal(err)
	}
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key, Leaf: leaf}
}

func TestVerifiedConnectionCannotOutliveCertificate(t *testing.T) {
	ca, _ := testCA(t)
	cert := testLeaf(t, ca, x509.ExtKeyUsageClientAuth)
	s := tls.ConnectionState{HandshakeComplete: true, Version: tls.VersionTLS13, PeerCertificates: []*x509.Certificate{cert.Leaf}, VerifiedChains: [][]*x509.Certificate{{cert.Leaf, ca.Leaf}}}
	if _, err := verifiedLeaf(s, time.Now()); err != nil {
		t.Fatal(err)
	}
	if _, err := verifiedLeaf(s, cert.Leaf.NotAfter.Add(time.Second)); err == nil {
		t.Fatal("expired connection accepted")
	}
	s.VerifiedChains = nil
	if _, err := verifiedLeaf(s, time.Now()); err == nil {
		t.Fatal("unverified peer accepted")
	}
}

func TestEveryWorkerRequestCarriesAuthenticatedHostIdentity(t *testing.T) {
	s := &pb.WorkerSession{WorkerId: "host"}
	a := &pb.AttemptAuthority{WorkerId: "host"}
	requests := map[string]proto.Message{
		"RegisterWorker":     &pb.RegisterWorkerRequest{WorkerId: "host"},
		"Heartbeat":          &pb.HeartbeatRequest{Session: s},
		"AcquireWork":        &pb.AcquireWorkRequest{Session: s},
		"ListAssignments":    &pb.ListAssignmentsRequest{Session: s},
		"ReportPhase":        &pb.ReportPhaseRequest{Authority: a},
		"RenewLeases":        &pb.RenewLeasesRequest{Session: s},
		"CreateUpload":       &pb.CreateUploadRequest{Authority: a},
		"GrantUploadPart":    &pb.GrantUploadPartRequest{Authority: a},
		"FinalizeUpload":     &pb.FinalizeUploadRequest{Authority: a},
		"RegisterLogSegment": &pb.RegisterLogSegmentRequest{Authority: a},
		"CompleteAttempt":    &pb.CompleteAttemptRequest{Authority: a},
	}
	// Derive coverage from the shared service descriptor so a new RPC cannot
	// silently bypass the host-binding test when its request shape is added.
	methods := pb.File_dispatch_worker_v1_worker_proto.Services().ByName("WorkerService").Methods()
	for i := 0; i < methods.Len(); i++ {
		method := methods.Get(i)
		request, ok := requests[string(method.Name())]
		if !ok {
			t.Errorf("missing host-binding fixture for RPC %s", method.Name())
			continue
		}
		t.Run(string(method.Name()), func(t *testing.T) {
			if request.ProtoReflect().Descriptor().FullName() != method.Input().FullName() {
				t.Fatal("fixture uses the wrong RPC input type")
			}
			if requestWorkerID(request) != "host" {
				t.Fatal("request lacks host identity")
			}
			if err := bindWorker(request, "host"); err != nil {
				t.Fatal("matching authenticated host rejected", err)
			}
			if err := bindWorker(request, "other-host"); status.Code(err) != codes.PermissionDenied {
				t.Fatal("host impersonation accepted", err)
			}
			empty := request.ProtoReflect().Type().New().Interface()
			if requestWorkerID(empty) != "" {
				t.Fatal("missing authority invented host identity")
			}
			if err := bindWorker(empty, "host"); status.Code(err) != codes.InvalidArgument {
				t.Fatal("missing authority accepted", err)
			}
		})
	}
	if len(requests) != methods.Len() {
		t.Errorf("host-binding fixture count=%d RPC count=%d", len(requests), methods.Len())
	}
	for _, request := range []any{nil, &pb.WorkerSession{WorkerId: "host"}} {
		if requestWorkerID(request) != "" {
			t.Fatal("unsupported request supplied host identity")
		}
		if err := bindWorker(request, "host"); status.Code(err) != codes.InvalidArgument {
			t.Fatal("unsupported request accepted", err)
		}
	}
}
