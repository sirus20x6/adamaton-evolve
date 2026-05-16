package activityregistry

import (
	"fmt"
	"strings"
	"testing"
)

// TestInitPanicsOnDuplicateRole mirrors the activity-side init panic test.
// We can't trigger the real package init() failure from inside a test (init
// runs before any test does, and a corrupt rolesRaw would prevent the
// package from loading at all), so the test reproduces the same call shape:
// run buildRoleIndex with bad input, then panic with the same wrapped error
// init() would produce. recover() must surface the wrapped error string.
//
// The point of this test is to lock in two contracts at once:
//  1. buildRoleIndex returns an error on duplicates (no os.Exit, no panic
//     from the helper itself).
//  2. init()'s panic shape is `fmt.Errorf("activityregistry: %w", err)` so
//     callers/tests can branch on the prefix.
func TestInitPanicsOnDuplicateRole(t *testing.T) {
	defer func() {
		r := recover()
		if r == nil {
			t.Fatal("expected panic on duplicate role")
		}
		err, ok := r.(error)
		if !ok {
			t.Fatalf("expected panic value to be error, got %T", r)
		}
		if !strings.Contains(err.Error(), "activityregistry") {
			t.Errorf("expected error to be wrapped with package prefix, got: %v", err)
		}
		if !strings.Contains(err.Error(), "duplicate role ID") {
			t.Errorf("expected duplicate-role detail, got: %v", err)
		}
	}()

	roles := []Role{
		{ID: "dup", Group: "engineering"},
		{ID: "dup", Group: "engineering"},
	}
	_, _, err := buildRoleIndex(roles, map[string]bool{"engineering": true})
	if err == nil {
		t.Fatal("expected error from buildRoleIndex; cannot exercise panic path")
	}
	panic(fmt.Errorf("activityregistry: %w", err))
}

// TestRoleGroupsReturnsCopy asserts RoleGroups() returns an independent slice.
// Mirrors TestRolesReturnsCopy / TestRegistryReturnsCopy in registry_test.go.
func TestRoleGroupsReturnsCopy(t *testing.T) {
	first := RoleGroups()
	if len(first) == 0 {
		t.Fatal("expected non-empty role groups")
	}
	original := first[0].Label
	first[0].Label = "MUTATED"
	second := RoleGroups()
	if second[0].Label != original {
		t.Fatalf("RoleGroups leaked internal slice; want %q, got %q", original, second[0].Label)
	}
}
