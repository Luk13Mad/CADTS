package application

import (
	"errors"
	"testing"

	"github.com/Luk13Mad/cadts/internal/process"
)

func TestCompileTwinMembership(t *testing.T) {
	twin := TwinDefinition{
		ID: "twin-1", ProjectID: "project-1",
		Spec: process.DAGSpec{Version: "v1", Stages: []process.DAGStage{{ID: "draft"}}},
	}
	memberships := []struct {
		name       string
		membership Membership
		allowed    bool
	}{
		{"owner", Membership{"project-1", "user-1", RoleOwner}, true},
		{"creator", Membership{"project-1", "user-1", RoleCreator}, true},
		{"consumer", Membership{"project-1", "user-1", RoleConsumer}, false},
		{"owner in another project", Membership{"project-2", "user-1", RoleOwner}, false},
		{"another user's ownership", Membership{"project-1", "user-2", RoleOwner}, false},
		{"missing membership", Membership{}, false},
	}
	for _, test := range memberships {
		t.Run(test.name, func(t *testing.T) {
			plan, err := CompileTwin("user-1", test.membership, twin, process.CatalogSnapshot{})
			if test.allowed {
				if err != nil || plan.Digest == "" {
					t.Fatalf("expected a compiled plan, got %+v, %v", plan, err)
				}
			} else if !errors.Is(err, ErrForbidden) {
				t.Fatalf("expected forbidden, got %v", err)
			}
		})
	}
}

func TestAuthorizationPolicies(t *testing.T) {
	owner := Membership{"p1", "owner", RoleOwner}
	creator := Membership{"p1", "creator", RoleCreator}
	consumer := Membership{"p1", "consumer", RoleConsumer}

	if err := Authorize(consumer, "p1", "consumer", ActionPredict); err != nil {
		t.Fatalf("consumer should predict: %v", err)
	}
	if err := Authorize(consumer, "p1", "consumer", ActionTrain); !errors.Is(err, ErrForbidden) {
		t.Fatalf("consumer should not train: %v", err)
	}
	if !CanViewJob(owner, "p1", "consumer", ActionPredict) {
		t.Fatal("owner should view all project jobs")
	}
	if CanViewJob(consumer, "p1", "other", ActionPredict) {
		t.Fatal("consumer should not view another consumer's job")
	}
	if CanViewJob(consumer, "p1", "consumer", ActionTrain) {
		t.Fatal("consumer should not view train job")
	}
	if !CanViewJob(creator, "p1", "creator", ActionTrain) {
		t.Fatal("creator should view own train job")
	}

	members := map[string]Role{"owner": RoleOwner, "creator": RoleCreator}
	if err := ValidateMembershipChange(creator, members, "p1", "creator", "consumer", RoleConsumer); !errors.Is(err, ErrForbidden) {
		t.Fatalf("creator should not manage members: %v", err)
	}
	if err := ValidateMembershipChange(owner, members, "p1", "owner", "owner", RoleCreator); !errors.Is(err, ErrInvalidMembership) {
		t.Fatalf("removing last owner should fail: %v", err)
	}
	if err := ValidateMembershipChange(owner, members, "p1", "owner", "new", Role("admin")); !errors.Is(err, ErrInvalidMembership) {
		t.Fatalf("unknown role should fail: %v", err)
	}
	if err := ValidateMembershipChange(owner, members, "p1", "owner", "creator", ""); err != nil {
		t.Fatalf("removing non-owner should succeed: %v", err)
	}
}
