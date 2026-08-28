//go:build integration

package integration_test

import (
	"errors"
	"testing"
	"time"
)

func TestComposeResumeRetriesAfterUnpauseFailure(t *testing.T) {
	state := composeServiceState{State: "paused"}
	unpauseCalls := 0
	waitCalls := 0
	resume := &composeResume{
		service: "redis",
		inspect: func(string) (composeServiceState, error) {
			return state, nil
		},
		unpause: func(string) error {
			unpauseCalls++
			if unpauseCalls == 1 {
				return errors.New("temporary unpause failure")
			}
			state = composeServiceState{State: "running", Health: "starting"}
			return nil
		},
		waitHealthy: func(string, time.Duration) error {
			waitCalls++
			state = composeServiceState{State: "running", Health: "healthy"}
			return nil
		},
	}

	if err := resume.restore(); err == nil {
		t.Fatal("first restore() error = nil, want unpause failure")
	}
	if err := resume.restore(); err != nil {
		t.Fatalf("retry restore() error = %v", err)
	}
	if unpauseCalls != 2 || waitCalls != 1 || !resume.restored {
		t.Fatalf("retry calls/restored = %d/%d/%v, want 2/1/true", unpauseCalls, waitCalls, resume.restored)
	}
}

func TestComposeResumeRetriesHealthWaitWithoutSecondUnpause(t *testing.T) {
	state := composeServiceState{State: "paused"}
	unpauseCalls := 0
	waitCalls := 0
	resume := &composeResume{
		service: "kafka",
		inspect: func(string) (composeServiceState, error) {
			return state, nil
		},
		unpause: func(string) error {
			unpauseCalls++
			state = composeServiceState{State: "running", Health: "starting"}
			return nil
		},
		waitHealthy: func(string, time.Duration) error {
			waitCalls++
			if waitCalls == 1 {
				return errors.New("temporary health failure")
			}
			state = composeServiceState{State: "running", Health: "healthy"}
			return nil
		},
	}

	if err := resume.restore(); err == nil {
		t.Fatal("first restore() error = nil, want health failure")
	}
	if err := resume.restore(); err != nil {
		t.Fatalf("retry restore() error = %v", err)
	}
	if unpauseCalls != 1 || waitCalls != 2 || !resume.restored {
		t.Fatalf("retry calls/restored = %d/%d/%v, want 1/2/true", unpauseCalls, waitCalls, resume.restored)
	}
}
