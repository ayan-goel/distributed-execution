package store

import (
	"math/rand"
	"reflect"
	"testing"
)

// This oracle describes the one-attempt specification independently of store
// transition helpers. The integration adapter binds opaque IDs, not state policy.
type lifecycleModel struct {
	job, phase, reservation          string
	cancelled, expired               bool
	declared, verified, acknowledged bool
	firstRenewal                     string
}

func (m lifecycleModel) live() bool {
	return m.phase == "ASSIGNED" || m.phase == "STARTING" || m.phase == "RUNNING" || m.phase == "FINALIZING"
}

func (m lifecycleModel) authorityDecision() string {
	if !m.live() {
		return "ALREADY_TERMINAL"
	}
	if m.expired {
		return "FENCED"
	}
	if m.cancelled {
		return "STOP_REQUESTED"
	}
	return "ACCEPTED"
}

func (m lifecycleModel) step(op string) (lifecycleModel, string) {
	next := m
	switch op {
	case "assign":
		if m.phase == "" {
			if m.job != "QUEUED" {
				return next, "NO_WORK"
			}
			next.job, next.phase, next.reservation = "ACTIVE", "ASSIGNED", "active"
			return next, "ACCEPTED"
		}
		return next, m.authorityDecision()
	case "cancel":
		switch m.job {
		case "QUEUED":
			next.job, next.cancelled = "CANCELLED", true
		case "ACTIVE":
			next.job, next.cancelled = "CANCELLING", true
		}
		return next, "OK"
	case "reap":
		if !m.live() || !m.expired {
			return next, "NO_REAP"
		}
		next.job, next.phase, next.reservation = "FAILED", "LOST", "quarantined"
		if m.cancelled {
			next.job, next.phase = "CANCELLED", "CANCELLED"
		}
		return next, "REAPED"
	}
	if m.phase == "" {
		return next, "SKIP"
	}
	switch op {
	case "wait_expired":
		if !m.acknowledged || m.expired {
			return next, "SKIP"
		}
		next.expired = true
		return next, "WAITED"
	case "expire":
		if !m.live() || m.expired {
			return next, "SKIP"
		}
		next.expired = true
		return next, "EXPIRED"
	case "probe":
		if m.live() {
			return next, "NO_ASSIGNMENT"
		}
	case "disconnect":
		return next, "CONTEXT_CANCELLED"
	case "renew":
		decision := m.authorityDecision()
		if next.firstRenewal == "" {
			next.firstRenewal = decision
		}
		return next, decision
	case "renew_replay":
		if m.firstRenewal != "" {
			if m.firstRenewal != "ACCEPTED" {
				return next, m.firstRenewal
			}
			return next, m.authorityDecision()
		}
	case "start", "run", "exit", "declare", "verify":
		if op == "verify" && !m.declared {
			return next, "SKIP"
		}
		if decision := m.authorityDecision(); decision != "ACCEPTED" {
			return next, decision
		}
		switch op {
		case "start":
			if m.phase != "ASSIGNED" && m.phase != "STARTING" {
				return next, "INVALID"
			}
			next.phase = "STARTING"
		case "run":
			if m.phase != "STARTING" && m.phase != "RUNNING" {
				return next, "INVALID"
			}
			next.phase = "RUNNING"
		case "exit":
			if m.phase != "STARTING" && m.phase != "RUNNING" && m.phase != "FINALIZING" {
				return next, "INVALID"
			}
			next.phase = "FINALIZING"
		case "declare":
			if m.phase != "FINALIZING" {
				return next, "INVALID"
			}
			next.declared = true
		case "verify":
			next.verified = true
		}
		return next, "ACCEPTED"
	case "complete", "ack":
		if m.acknowledged {
			return next, "ACCEPTED"
		}
		if op == "ack" && !m.cancelled {
			return next, "SKIP"
		}
		decision := m.authorityDecision()
		if op != "ack" || decision != "STOP_REQUESTED" {
			if decision != "ACCEPTED" {
				return next, decision
			}
		}
		if op == "complete" && !m.verified {
			return next, "INVALID"
		}
		next.job, next.phase, next.reservation, next.acknowledged = "SUCCEEDED", "SUCCEEDED", "released", true
		if op == "ack" {
			next.job, next.phase = "CANCELLED", "CANCELLED"
		}
		return next, "ACCEPTED"
	}
	return next, "SKIP"
}

func lifecycleTrace(seed int64) []string {
	prefixes := [][]string{
		{"assign", "probe", "renew", "disconnect", "renew", "renew_replay"},
		{"assign", "complete", "start", "run", "exit", "declare", "verify", "complete", "cancel"},
		{"assign", "cancel", "ack", "complete"},
		{"assign", "expire", "renew", "reap"},
		{"assign", "start", "exit", "declare", "verify", "expire", "complete", "reap"},
		{"cancel", "assign"},
		{"assign", "cancel", "expire", "ack", "reap"},
		{"assign", "start", "exit", "declare", "verify", "cancel", "complete", "ack"},
		{"assign", "start", "cancel", "run", "ack"},
		{"assign", "start", "expire", "run", "reap"},
		{"assign", "start", "run", "cancel", "exit", "ack"},
		{"assign", "start", "run", "expire", "exit", "reap"},
		{"assign", "start", "exit", "cancel", "declare", "ack"},
		{"assign", "start", "exit", "expire", "declare", "reap"},
		{"assign", "start", "exit", "declare", "cancel", "verify", "ack"},
		{"assign", "start", "exit", "declare", "expire", "verify", "reap"},
	}
	ops := []string{"assign", "probe", "renew", "renew_replay", "start", "run", "exit", "declare", "verify", "complete", "cancel", "ack", "expire", "reap", "disconnect"}
	trace := append([]string(nil), prefixes[int(seed)%len(prefixes)]...)
	// One trace crosses the original deadline without mutating terminal evidence.
	if seed == 1 {
		trace = append(trace, "wait_expired", "complete")
	}
	random := rand.New(rand.NewSource(seed))
	for len(trace) < 24 {
		trace = append(trace, ops[random.Intn(len(ops))])
	}
	return trace
}

func TestLifecycleModelContractExamples(t *testing.T) {
	for _, test := range []struct {
		trace                   []string
		job, phase, reservation string
		acknowledged            bool
	}{
		{[]string{"assign", "start", "exit", "declare", "verify"}, "ACTIVE", "FINALIZING", "active", false},
		{[]string{"assign", "start", "exit", "declare", "verify", "complete", "cancel", "wait_expired", "complete"}, "SUCCEEDED", "SUCCEEDED", "released", true},
		{[]string{"assign", "cancel", "ack", "complete"}, "CANCELLED", "CANCELLED", "released", true},
		{[]string{"assign", "expire", "complete", "renew", "reap"}, "FAILED", "LOST", "quarantined", false},
		{[]string{"assign", "cancel", "expire", "ack", "reap"}, "CANCELLED", "CANCELLED", "quarantined", false},
		{[]string{"cancel", "assign", "start", "exit", "declare", "verify", "complete"}, "CANCELLED", "", "", false},
	} {
		state := lifecycleModel{job: "QUEUED"}
		for _, op := range test.trace {
			state, _ = state.step(op)
		}
		if state.job != test.job || state.phase != test.phase || state.reservation != test.reservation || state.acknowledged != test.acknowledged {
			t.Fatal("oracle violates the explicit lifecycle example", test.trace, state)
		}
	}
	for seed := int64(0); seed < 32; seed++ {
		if !reflect.DeepEqual(lifecycleTrace(seed), lifecycleTrace(seed)) || len(lifecycleTrace(seed)) != 24 {
			t.Fatal("trace generation is not bounded and reproducible", seed)
		}
	}
}
