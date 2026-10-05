package raft

import (
	"os"
	"strings"
	"testing"

	"github.com/cmu440/internal/aidisclosure"
)

func TestAIDisclosure(t *testing.T) {
	contents, err := os.ReadFile("AI_DISCLOSURE.md")
	if err != nil {
		t.Fatalf("AI_DISCLOSURE.md must be included in the raft directory: %v", err)
	}
	if problems := aidisclosure.Validate(contents); len(problems) != 0 {
		t.Fatalf("AI_DISCLOSURE.md is incomplete:\n- %s", strings.Join(problems, "\n- "))
	}
}
