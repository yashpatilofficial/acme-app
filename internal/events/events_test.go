package events

import (
	"errors"
	"testing"
)

func TestDecode(t *testing.T) {
	valid := `{"schema_version":1,"id":7,"name":"sensor","quantity":3,"created_at":"2026-01-02T03:04:05Z","producer":"acme-api@test"}`
	cases := []struct {
		name    string
		payload string
		wantErr bool
	}{
		{"valid", valid, false},
		{"not json", `{oops`, true},
		{"wrong schema", `{"schema_version":2,"id":7,"name":"x","quantity":1,"created_at":"2026-01-02T03:04:05Z"}`, true},
		{"missing id", `{"schema_version":1,"name":"x","quantity":1,"created_at":"2026-01-02T03:04:05Z"}`, true},
		{"blank name", `{"schema_version":1,"id":1,"name":"  ","quantity":1,"created_at":"2026-01-02T03:04:05Z"}`, true},
		{"negative quantity", `{"schema_version":1,"id":1,"name":"x","quantity":-1,"created_at":"2026-01-02T03:04:05Z"}`, true},
		{"no timestamp", `{"schema_version":1,"id":1,"name":"x","quantity":1}`, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ev, err := Decode([]byte(tc.payload))
			if tc.wantErr {
				if !errors.Is(err, ErrInvalid) {
					t.Fatalf("want ErrInvalid, got %v", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if ev.ID != 7 || ev.Name != "sensor" || ev.Producer != "acme-api@test" {
				t.Fatalf("decoded wrong event: %+v", ev)
			}
		})
	}
}
