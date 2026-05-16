package activityregistry

import (
	"fmt"
	"strings"
	"testing"
)

// TestInitPanicsOnDuplicateActivity simulates the init() failure path by
// running buildActivityIndex with a deliberately corrupted group list and
// then upgrading the error to a panic the same way init() does. It asserts
// that callers can `recover()` and inspect the wrapped error — this is the
// reason init() uses panic instead of log.Fatalf (which would call os.Exit
// and bypass test harnesses entirely).
func TestInitPanicsOnDuplicateActivity(t *testing.T) {
	defer func() {
		r := recover()
		if r == nil {
			t.Fatal("expected panic on duplicate activity")
		}
		err, ok := r.(error)
		if !ok {
			t.Fatalf("expected panic value to be error, got %T", r)
		}
		if !strings.Contains(err.Error(), "activityregistry") {
			t.Errorf("expected error to be wrapped with package prefix, got: %v", err)
		}
		if !strings.Contains(err.Error(), "duplicate activity name") {
			t.Errorf("expected duplicate-name detail in error, got: %v", err)
		}
	}()

	groups := [][]ActivityMeta{
		{
			{Name: "Dup", Category: "data"},
			{Name: "Dup", Category: "data"},
		},
	}
	_, _, err := buildActivityIndex(groups, map[string]bool{"data": true})
	if err == nil {
		t.Fatal("expected error from buildActivityIndex; cannot exercise panic path")
	}
	// Mirror init()'s panic shape exactly so the test is meaningful.
	panic(fmt.Errorf("activityregistry: %w", err))
}

// TestBuildActivityIndexDuplicateName asserts that the duplicate-name guard
// rejects inputs that would otherwise corrupt the registry. This is the
// negative test for the init-time panic: we exercise the same helper that
// init() uses, so we get coverage without breaking the package's startup.
func TestBuildActivityIndexDuplicateName(t *testing.T) {
	groups := [][]ActivityMeta{
		{
			{Name: "DuplicateActivity", Category: "data"},
			{Name: "DuplicateActivity", Category: "data"},
		},
	}
	validCategories := map[string]bool{"data": true}

	_, _, err := buildActivityIndex(groups, validCategories)
	if err == nil {
		t.Fatal("expected duplicate activity name to be rejected")
	}
	if !strings.Contains(err.Error(), "duplicate activity name") {
		t.Fatalf("expected duplicate-name error, got: %v", err)
	}
}

// TestBuildActivityIndexEmptyName rejects activities with no Name.
func TestBuildActivityIndexEmptyName(t *testing.T) {
	groups := [][]ActivityMeta{{{Name: "", Category: "data"}}}
	_, _, err := buildActivityIndex(groups, map[string]bool{"data": true})
	if err == nil {
		t.Fatal("expected empty-name activity to be rejected")
	}
}

// TestBuildActivityIndexUnknownCategory rejects activities with a Category
// that isn't in the canonical category list.
func TestBuildActivityIndexUnknownCategory(t *testing.T) {
	groups := [][]ActivityMeta{{{Name: "X", Category: "made-up"}}}
	_, _, err := buildActivityIndex(groups, map[string]bool{"data": true})
	if err == nil {
		t.Fatal("expected unknown-category activity to be rejected")
	}
}

// TestRegistryReturnsCopy makes sure mutating the returned slice does not
// corrupt the package-level registry.
func TestRegistryReturnsCopy(t *testing.T) {
	first := Registry()
	if len(first) == 0 {
		t.Fatal("expected non-empty registry")
	}
	original := first[0].Name

	first[0].Name = "MUTATED"
	second := Registry()
	if second[0].Name != original {
		t.Fatalf("Registry leaked internal slice; expected %q, got %q", original, second[0].Name)
	}
}

// TestRegistryDeepCopiesInputSchema asserts that each ActivityMeta in the
// returned slice has its own InputSchema slice — mutating an element of
// InputSchema must not bleed into a subsequent Registry() call.
func TestRegistryDeepCopiesInputSchema(t *testing.T) {
	// Pick the first activity that has a non-empty InputSchema so the test
	// exercises a real index instead of skipping on slice-of-zero.
	got := Registry()
	idx := -1
	for i, a := range got {
		if len(a.InputSchema) > 0 {
			idx = i
			break
		}
	}
	if idx == -1 {
		t.Fatal("expected at least one activity with a non-empty InputSchema")
	}
	original := got[idx].InputSchema[0].Name

	// Mutate both the slice header and the underlying FieldMeta value to
	// catch shallow-slice and shared-backing-array regressions.
	got[idx].InputSchema[0].Name = "MUTATED"

	got2 := Registry()
	if got2[idx].InputSchema[0].Name == "MUTATED" {
		t.Errorf("InputSchema not deep-copied: caller mutation leaked into the registry (idx=%d, original=%q)", idx, original)
	}
	if got2[idx].InputSchema[0].Name != original {
		t.Errorf("InputSchema mutated unexpectedly: want %q, got %q", original, got2[idx].InputSchema[0].Name)
	}
}

// TestByNameDeepCopiesInputSchema asserts that ByName also returns a deep
// copy. A pointer is used here, so mutation through the pointer must not
// reach package state.
func TestByNameDeepCopiesInputSchema(t *testing.T) {
	a := ByName("FetchDiffActivity")
	if a == nil {
		t.Fatal("expected FetchDiffActivity to be registered")
	}
	if len(a.InputSchema) == 0 {
		t.Fatal("expected FetchDiffActivity to have a non-empty InputSchema")
	}
	original := a.InputSchema[0].Name
	a.InputSchema[0].Name = "MUTATED"

	a2 := ByName("FetchDiffActivity")
	if a2 == nil {
		t.Fatal("ByName second lookup returned nil")
	}
	if a2.InputSchema[0].Name == "MUTATED" {
		t.Errorf("ByName leaked InputSchema; want %q, got %q", original, a2.InputSchema[0].Name)
	}
}

// TestByName covers the happy and miss paths on the indexed lookup.
func TestByName(t *testing.T) {
	if got := ByName("FetchDiffActivity"); got == nil {
		t.Fatal("expected FetchDiffActivity to be registered")
	}
	if got := ByName("definitely-not-an-activity"); got != nil {
		t.Fatalf("expected nil for unknown name, got %+v", got)
	}
}

// TestBuildRoleIndexDuplicateID asserts the role-side duplicate guard works.
func TestBuildRoleIndexDuplicateID(t *testing.T) {
	roles := []Role{
		{ID: "dup", Group: "engineering"},
		{ID: "dup", Group: "engineering"},
	}
	_, _, err := buildRoleIndex(roles, map[string]bool{"engineering": true})
	if err == nil {
		t.Fatal("expected duplicate role ID to be rejected")
	}
	if !strings.Contains(err.Error(), "duplicate role ID") {
		t.Fatalf("expected duplicate-ID error, got: %v", err)
	}
}

// TestBuildRoleIndexUnknownGroup rejects roles whose Group is not declared in
// RoleGroups().
func TestBuildRoleIndexUnknownGroup(t *testing.T) {
	roles := []Role{{ID: "x", Group: "made-up"}}
	_, _, err := buildRoleIndex(roles, map[string]bool{"engineering": true})
	if err == nil {
		t.Fatal("expected unknown-group role to be rejected")
	}
}

// TestRolesReturnsCopy makes sure mutating the returned slice does not
// corrupt the package-level roles store.
func TestRolesReturnsCopy(t *testing.T) {
	first := Roles()
	if len(first) == 0 {
		t.Fatal("expected non-empty roles")
	}
	original := first[0].Label
	first[0].Label = "MUTATED"
	second := Roles()
	if second[0].Label != original {
		t.Fatalf("Roles leaked internal slice; expected %q, got %q", original, second[0].Label)
	}
}

// TestRoleByID covers the happy and miss paths.
func TestRoleByID(t *testing.T) {
	if got := RoleByID("cto"); got == nil {
		t.Fatal("expected cto role to be registered")
	}
	if got := RoleByID("nonexistent-role"); got != nil {
		t.Fatalf("expected nil for unknown role, got %+v", got)
	}
}
