package application

import (
	"errors"
	"fmt"

	"github.com/Luk13Mad/cadts/internal/process"
)

type Role string

const (
	RoleOwner    Role = "owner"
	RoleCreator  Role = "creator"
	RoleConsumer Role = "consumer"
)

func (r Role) Valid() bool {
	return r == RoleOwner || r == RoleCreator || r == RoleConsumer
}

type Action string

const (
	ActionPredict       Action = "predict"
	ActionTrain         Action = "train"
	ActionManageMembers Action = "manage_members"
)

type Membership struct {
	ProjectID string
	UserID    string
	Role      Role
}

type TwinDefinition struct {
	ID        string
	ProjectID string
	Spec      process.DAGSpec
}

var (
	ErrForbidden         = errors.New("project action forbidden")
	ErrInvalidMembership = errors.New("invalid membership change")
)

// Can reports whether role permits action within a project.
func Can(role Role, action Action) bool {
	switch action {
	case ActionPredict:
		return role.Valid()
	case ActionTrain:
		return role == RoleOwner || role == RoleCreator
	case ActionManageMembers:
		return role == RoleOwner
	default:
		return false
	}
}

// Authorize checks that membership belongs to userID in projectID and permits action.
func Authorize(membership Membership, projectID, userID string, action Action) error {
	if userID == "" || projectID == "" || membership.UserID != userID || membership.ProjectID != projectID {
		return ErrForbidden
	}
	if !Can(membership.Role, action) {
		return ErrForbidden
	}
	return nil
}

// CanViewJob reports whether membership may inspect or cancel a job in jobProjectID.
func CanViewJob(membership Membership, jobProjectID, jobUserID string, kind Action) bool {
	if membership.ProjectID == "" || membership.UserID == "" || membership.ProjectID != jobProjectID {
		return false
	}
	if membership.Role == RoleOwner {
		return true
	}
	return membership.UserID == jobUserID && Can(membership.Role, kind)
}

// ValidateMembershipChange checks that actor may change targetUser's role to
// newRole (empty removes membership) while preserving at least one project owner.
func ValidateMembershipChange(actor Membership, members map[string]Role, projectID, actorID, targetUser string, newRole Role) error {
	if err := Authorize(actor, projectID, actorID, ActionManageMembers); err != nil {
		return err
	}
	if newRole != "" && !newRole.Valid() {
		return fmt.Errorf("%w: unknown project role", ErrInvalidMembership)
	}
	if newRole == RoleOwner {
		return nil
	}
	for user, role := range members {
		if user != targetUser && role == RoleOwner {
			return nil
		}
	}
	return fmt.Errorf("%w: a project needs at least one owner", ErrInvalidMembership)
}

// CompileTwin checks permission to compile an authored definition. The caller
// supplies the authenticated user's ID, current stored membership and project catalog.
func CompileTwin(userID string, membership Membership, twin TwinDefinition, catalog process.CatalogSnapshot) (process.CompiledPlan, error) {
	if err := Authorize(membership, twin.ProjectID, userID, ActionTrain); err != nil {
		return process.CompiledPlan{}, err
	}
	return process.Compile(twin.Spec, catalog)
}
