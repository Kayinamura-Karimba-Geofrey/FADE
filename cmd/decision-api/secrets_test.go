package main

import (
	"strings"
	"testing"
)

func TestCheckSecrets(t *testing.T) {
	strong := strings.Repeat("a1", 16)
	cases := []struct {
		name, jwt, pseudonym, bootstrap string
		ok                              bool
	}{
		{"strong", strong, strong, strong, true},
		{"optional values unset", strong, "", "", true},
		{"empty jwt", "", strong, strong, false},
		{"example jwt", "change-me", strong, strong, false},
		{"short jwt", strong[:31], strong, strong, false},
		{"example pseudonym key", strong, "change-me-pseudonym", strong, false},
		{"example admin password", strong, strong, "change-me-admin", false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if err := checkSecrets(c.jwt, c.pseudonym, c.bootstrap); (err == nil) != c.ok {
				t.Fatalf("err=%v want ok=%v", err, c.ok)
			}
		})
	}
}
