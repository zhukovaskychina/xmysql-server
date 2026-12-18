package main

import "testing"

func TestSoakMix(t *testing.T) {
	counts := make(map[string]int)
	for i := range 1000 {
		counts[soakOperation(i)]++
	}
	for k, want := range map[string]int{"hot": 50, "locked": 100, "read": 600, "update": 200, "rollback": 50} {
		if counts[k] != want {
			t.Fatalf("%s: got %d want %d", k, counts[k], want)
		}
	}
}
