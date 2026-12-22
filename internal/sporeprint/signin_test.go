package sporeprint

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestCredentialsFromTheOldName(t *testing.T) {
	for _, in := range []string{
		`{"gatehouse": "http://amanita:4849", "person": "lain", "refresh_token": "r1"}`,
		`{"sporeprint": "http://amanita:4849", "person": "lain", "refresh_token": "r1"}`,
	} {
		var c Credentials
		if err := json.Unmarshal([]byte(in), &c); err != nil {
			t.Fatal(err)
		}
		if c != (Credentials{Sporeprint: "http://amanita:4849", Person: "lain", RefreshToken: "r1"}) {
			t.Fatalf("%s read as %+v", in, c)
		}
		out, err := json.Marshal(c)
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(string(out), "gatehouse") {
			t.Fatalf("still written under the old name: %s", out)
		}
	}
}
