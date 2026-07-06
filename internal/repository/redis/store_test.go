package redis

import "testing"

func TestReleaseHoldScriptChecksOwner(t *testing.T) {
	if releaseHoldIfOwnerScript == "" {
		t.Fatal("release script must not be empty")
	}
	for _, part := range []string{"GET", "ARGV[1]", "DEL"} {
		if !contains(releaseHoldIfOwnerScript, part) {
			t.Fatalf("release script must contain %q", part)
		}
	}
}

func contains(s, sub string) bool {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return true
		}
	}
	return false
}
