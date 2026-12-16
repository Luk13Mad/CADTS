# `internal/application`

Mirrors [internal/application/twin.go](../../internal/application/twin.go).

## Purpose

Centralizes all project authorization policy (`Role`, `Action`, `Membership`, `Authorize`, `Can`, `CanViewJob`, `ValidateMembershipChange`, `ErrForbidden`, `ErrInvalidMembership`) and the authorized `CompileTwin` entry point so both the API and execution workers enforce identical rules.

## Roles, Actions, and Types

| Symbol | Definition |
| --- | --- |
| `Role` | `"owner"` (`RoleOwner`), `"creator"` (`RoleCreator`), `"consumer"` (`RoleConsumer`) |
| `Action` | `"predict"` (`ActionPredict`), `"train"` (`ActionTrain`), `"manage_members"` (`ActionManageMembers`) |
| `Membership` | Associates `ProjectID`, `UserID`, and `Role` |
| `Authorize` | Verifies user/project match and checks `Can(role, action)` |
| `CanViewJob` | Permits `owner` on all project jobs, or the job initiator when `Can(role, kind)` holds |
| `ValidateMembershipChange` | Requires `owner`, valid role (or empty to remove), and at least one remaining `owner` |
| `CompileTwin` | Checks `ActionTrain` authorization before delegating to `process.Compile` |

## Authorization Flow

```mermaid
flowchart TD
    Start["Authorize(membership, projectID, userID, action)"] --> CheckIDs{"userID != '' AND projectID != '' AND\nmembership matches user & project?"}
    CheckIDs -->|"no"| Forbidden["Return ErrForbidden"]
    CheckIDs -->|"yes"| CheckRole{"Can(role, action)?"}
    CheckRole -->|"yes"| Allow["Permit operation"]
    CheckRole -->|"no"| Forbidden
```
