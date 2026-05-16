package activityregistry

import (
	"fmt"
)

// Role represents an assignable role for workflow routing.
type Role struct {
	ID          string `json:"id"`
	Label       string `json:"label"`
	Group       string `json:"group"` // "c-suite", "engineering", "business"
	Description string `json:"description"`
}

// rolesAll is the canonical role list, built once at package init.
var rolesAll []Role

// rolesByID indexes rolesAll by ID for O(1) lookup.
var rolesByID map[string]Role

// roleGroupsAll is the canonical role-group list.
var roleGroupsAll []RoleGroupInfo

// rolesRaw returns the literal list of roles. Use Roles() in callers — this
// helper exists so init() can run authoring checks before the slice is frozen.
func rolesRaw() []Role {
	return []Role{
		// C-Suite
		{ID: "ceo", Label: "CEO", Group: "c-suite", Description: "Chief Executive Officer — final authority on strategic decisions"},
		{ID: "cfo", Label: "CFO", Group: "c-suite", Description: "Chief Financial Officer — budget, cost, and financial approvals"},
		{ID: "cto", Label: "CTO", Group: "c-suite", Description: "Chief Technology Officer — architectural and technology decisions"},
		{ID: "coo", Label: "COO", Group: "c-suite", Description: "Chief Operating Officer — operational process approvals"},
		{ID: "ciso", Label: "CISO", Group: "c-suite", Description: "Chief Information Security Officer — security and compliance sign-off"},

		// Engineering Leadership
		{ID: "vp_engineering", Label: "VP Engineering", Group: "engineering", Description: "VP of Engineering — cross-team technical decisions"},
		{ID: "engineering_manager", Label: "Engineering Manager", Group: "engineering", Description: "Engineering Manager — team-level approvals and prioritization"},
		{ID: "tech_lead", Label: "Tech Lead", Group: "engineering", Description: "Tech Lead — architectural review and design approval"},
		{ID: "staff_engineer", Label: "Staff Engineer", Group: "engineering", Description: "Staff Engineer — deep technical review on complex changes"},

		// Engineering IC
		{ID: "senior_dev", Label: "Senior Developer", Group: "engineering", Description: "Senior Developer — code review and mentorship"},
		{ID: "developer", Label: "Developer", Group: "engineering", Description: "Developer — standard code review"},
		{ID: "junior_dev", Label: "Junior Developer", Group: "engineering", Description: "Junior Developer — learning reviews with guidance"},

		// Engineering Specialties
		{ID: "devops", Label: "DevOps Engineer", Group: "engineering", Description: "DevOps — infrastructure, CI/CD, and deployment review"},
		{ID: "sre", Label: "SRE", Group: "engineering", Description: "Site Reliability Engineer — reliability, SLO, and incident review"},
		{ID: "qa_lead", Label: "QA Lead", Group: "engineering", Description: "QA Lead — test strategy and quality gate approval"},
		{ID: "qa_engineer", Label: "QA Engineer", Group: "engineering", Description: "QA Engineer — test review and verification"},
		{ID: "security_engineer", Label: "Security Engineer", Group: "engineering", Description: "Security Engineer — security-focused code review"},
		{ID: "dba", Label: "DBA", Group: "engineering", Description: "Database Administrator — schema and migration review"},

		// Business
		{ID: "product_manager", Label: "Product Manager", Group: "business", Description: "Product Manager — feature scope and requirement validation"},
		{ID: "product_owner", Label: "Product Owner", Group: "business", Description: "Product Owner — backlog priority and acceptance"},
		{ID: "marketing", Label: "Marketing", Group: "business", Description: "Marketing — branding, copy, and public-facing content review"},
		{ID: "sales", Label: "Sales", Group: "business", Description: "Sales — customer impact and pricing change review"},
		{ID: "legal", Label: "Legal", Group: "business", Description: "Legal — compliance, licensing, and regulatory review"},
		{ID: "hr", Label: "HR", Group: "business", Description: "HR — people data and policy-related changes"},
		{ID: "finance", Label: "Finance", Group: "business", Description: "Finance — cost implications and budget impact review"},
		{ID: "design", Label: "Designer", Group: "business", Description: "Designer — UI/UX review for user-facing changes"},
	}
}

// roleGroupsRaw returns the literal list of role groups.
func roleGroupsRaw() []RoleGroupInfo {
	return []RoleGroupInfo{
		{ID: "c-suite", Label: "C-Suite", Icon: "👔"},
		{ID: "engineering", Label: "Engineering", Icon: "💻"},
		{ID: "business", Label: "Business", Icon: "📊"},
	}
}

// buildRoleIndex flattens roles into a slice + map and validates that every
// role has a non-empty unique ID and a known Group. Errors surface authoring
// mistakes; init() upgrades them to a panic.
func buildRoleIndex(roles []Role, validGroups map[string]bool) ([]Role, map[string]Role, error) {
	all := make([]Role, 0, len(roles))
	byID := make(map[string]Role, len(roles))
	for _, r := range roles {
		if r.ID == "" {
			return nil, nil, fmt.Errorf("role with empty ID")
		}
		if _, dup := byID[r.ID]; dup {
			return nil, nil, fmt.Errorf("duplicate role ID: %s", r.ID)
		}
		if !validGroups[r.Group] {
			return nil, nil, fmt.Errorf("role %s has unknown group %s", r.ID, r.Group)
		}
		byID[r.ID] = r
		all = append(all, r)
	}
	return all, byID, nil
}

func init() {
	roleGroupsAll = roleGroupsRaw()

	validGroups := make(map[string]bool, len(roleGroupsAll))
	for _, g := range roleGroupsAll {
		validGroups[g.ID] = true
	}

	all, byID, err := buildRoleIndex(rolesRaw(), validGroups)
	if err != nil {
		// panic (NOT log.Fatalf) so deferred cleanup runs and tests can
		// recover() to assert the failure. See registry.go for the full
		// rationale. Program still terminates if not recovered.
		panic(fmt.Errorf("activityregistry: %w", err))
	}
	rolesAll = all
	rolesByID = byID
}

// Roles returns a copy of all available roles for the workflow builder.
func Roles() []Role {
	out := make([]Role, len(rolesAll))
	copy(out, rolesAll)
	return out
}

// RoleGroups returns a copy of the ordered groups for the UI.
func RoleGroups() []RoleGroupInfo {
	out := make([]RoleGroupInfo, len(roleGroupsAll))
	copy(out, roleGroupsAll)
	return out
}

// RoleGroupInfo describes a role group for the UI.
type RoleGroupInfo struct {
	ID    string `json:"id"`
	Label string `json:"label"`
	Icon  string `json:"icon"`
}

// RoleByID returns a role by ID, or nil if not found.
func RoleByID(id string) *Role {
	r, ok := rolesByID[id]
	if !ok {
		return nil
	}
	return &r
}
