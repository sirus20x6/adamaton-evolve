package workerentry

import (
	"errors"
	"fmt"
	"testing"

	"go.temporal.io/api/serviceerror"
)

func TestIsAlreadyExistsErr(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want bool
	}{
		{"nil", nil, false},
		{"typed", serviceerror.NewAlreadyExists("schedule already running"), true},
		{"wrapped typed", fmt.Errorf("create: %w", serviceerror.NewAlreadyExists("x")), true},
		{"substring lower", errors.New("schedule already exists"), true},
		{"substring nospace", errors.New("AlreadyExists: dup"), true},
		{"unrelated", errors.New("connection refused"), false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := isAlreadyExistsErr(c.err); got != c.want {
				t.Fatalf("isAlreadyExistsErr(%v) = %v, want %v", c.err, got, c.want)
			}
		})
	}
}
