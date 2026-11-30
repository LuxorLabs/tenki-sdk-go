package workspace

import (
	"context"
	"errors"
	"fmt"
	"time"
	"unicode/utf8"

	"connectrpc.com/connect"
	pb "go.luxor.ai/sandbox/internal/proto/tenki/cloud/workspace/v1beta1"
	rpc "go.luxor.ai/sandbox/internal/proto/tenki/cloud/workspace/v1beta1/workspacev1beta1connect"
)

// WorkspaceVariableError is a failed variable RPC; Code is its RPC status.
type WorkspaceVariableError struct {
	Code  connect.Code
	cause error
}

func (e *WorkspaceVariableError) Error() string { return e.cause.Error() }
func (e *WorkspaceVariableError) Unwrap() error { return e.cause }
func workspaceVariableError(err error) error {
	var rpcError *connect.Error
	if !errors.As(err, &rpcError) {
		return err
	}
	return &WorkspaceVariableError{Code: rpcError.Code(), cause: err}
}

// WorkspaceVariable is a plain-text configuration value; unlike a secret, its value is returned.
type WorkspaceVariable struct {
	ID, WorkspaceID, Name, Value string
	// Repository (owner/name) whose CI jobs get the variable; empty for a workspace variable.
	Repository string
	// One-line note for the people who manage the variable.
	Description          string
	CreatedAt, UpdatedAt *time.Time
}

// VariableAvailability is where a variable applies.
type VariableAvailability string

const (
	// VariableAvailabilityWorkspace variables reach every Luxor CI job in the workspace, and sandboxes.
	VariableAvailabilityWorkspace VariableAvailability = "workspace"
	// VariableAvailabilityRepository variables reach only Luxor CI jobs in one repository.
	VariableAvailabilityRepository VariableAvailability = "repository"
)

type CreateVariableOptions struct {
	// Gives the variable only to CI jobs in this connected repository (owner/name); empty creates a workspace variable.
	Repository  string
	Description string
}

// UpdateVariableOptions changes only what is set, at least one field. The name cannot change.
type UpdateVariableOptions struct {
	// Nil keeps the value; a pointer to "" sets an empty value.
	Value *string
	// Nil keeps the description; a pointer to "" clears it.
	Description *string
	// Empty keeps the availability unless Repository is set; VariableAvailabilityRepository, or Repository alone, moves the variable there.
	Availability VariableAvailability
	Repository   string
}
type VariablePageOptions struct {
	PageSize uint32
	Cursor   string
	// Empty lists workspace and repository variables; Repository, with or without VariableAvailabilityRepository, narrows to one repository.
	Availability VariableAvailability
	Repository   string
}
type VariablePage struct {
	Variables  []WorkspaceVariable
	NextCursor string
}

// Variables manages workspace variables through WorkspaceClient.Variables.
type Variables struct {
	workspaceID string
	rpc         rpc.WorkspaceVariablesServiceClient
	secrets     rpc.WorkspaceSecretsServiceClient
}

func variable(v *pb.Variable) (WorkspaceVariable, error) {
	if v == nil {
		return WorkspaceVariable{}, errors.New("missing variable")
	}
	return WorkspaceVariable{ID: v.Id, WorkspaceID: v.WorkspaceId, Name: v.Name, Value: v.Value, Repository: v.Repository,
		Description: v.Description, CreatedAt: secretTime(v.CreatedAt), UpdatedAt: secretTime(v.UpdatedAt)}, nil
}

// variableAvailability treats a repository without an availability as repository availability and refuses
// workspace with a repository, as secretAvailability does.
func variableAvailability(availability VariableAvailability, repository string) (pb.VariableAvailability, error) {
	if repository != "" {
		if availability == VariableAvailabilityWorkspace {
			return 0, errors.New("availability workspace cannot be combined with a repository")
		}
		if err := checkRepository(repository); err != nil {
			return 0, err
		}
	}
	switch availability {
	case "":
		if repository != "" {
			return pb.VariableAvailability_VARIABLE_AVAILABILITY_REPOSITORY, nil
		}
		return pb.VariableAvailability_VARIABLE_AVAILABILITY_UNSPECIFIED, nil
	case VariableAvailabilityWorkspace:
		return pb.VariableAvailability_VARIABLE_AVAILABILITY_WORKSPACE, nil
	case VariableAvailabilityRepository:
		return pb.VariableAvailability_VARIABLE_AVAILABILITY_REPOSITORY, nil
	}
	return 0, fmt.Errorf("unknown variable availability %q", availability)
}

// Create creates a variable. With options.Repository, only CI jobs in that connected repository get it,
// in place of a workspace variable with the same name.
func (c *Variables) Create(ctx context.Context, name, value string, options CreateVariableOptions) (WorkspaceVariable, error) {
	if options.Repository != "" {
		if err := checkRepository(options.Repository); err != nil {
			return WorkspaceVariable{}, err
		}
	}
	// Invalid UTF-8 cannot be marshaled, so the request would fail with a misleading internal error.
	if !utf8.ValidString(value) {
		return WorkspaceVariable{}, errors.New("variable value must be valid UTF-8")
	}
	response, err := c.rpc.CreateVariable(ctx, connect.NewRequest(&pb.CreateVariableRequest{WorkspaceId: c.workspaceID, Name: name, Value: value,
		Repository: options.Repository, Description: options.Description}))
	if err != nil {
		return WorkspaceVariable{}, workspaceVariableError(err)
	}
	return variable(response.Msg.Variable)
}

func (c *Variables) Update(ctx context.Context, variableID string, options UpdateVariableOptions) (WorkspaceVariable, error) {
	availability, err := variableAvailability(options.Availability, options.Repository)
	if err != nil {
		return WorkspaceVariable{}, err
	}
	if availability == pb.VariableAvailability_VARIABLE_AVAILABILITY_REPOSITORY {
		if err := checkRepository(options.Repository); err != nil {
			return WorkspaceVariable{}, err
		}
	}
	if options.Value != nil && !utf8.ValidString(*options.Value) {
		return WorkspaceVariable{}, errors.New("variable value must be valid UTF-8")
	}
	response, err := c.rpc.UpdateVariable(ctx, connect.NewRequest(&pb.UpdateVariableRequest{WorkspaceId: c.workspaceID, VariableId: variableID,
		Value: options.Value, Description: options.Description, Availability: availability, Repository: options.Repository}))
	if err != nil {
		return WorkspaceVariable{}, workspaceVariableError(err)
	}
	return variable(response.Msg.Variable)
}

func (c *Variables) Get(ctx context.Context, variableID string) (WorkspaceVariable, error) {
	response, err := c.rpc.GetVariable(ctx, connect.NewRequest(&pb.GetVariableRequest{WorkspaceId: c.workspaceID, VariableId: variableID}))
	if err != nil {
		return WorkspaceVariable{}, workspaceVariableError(err)
	}
	return variable(response.Msg.Variable)
}

// Delete deletes the variable for good and returns it as it was.
func (c *Variables) Delete(ctx context.Context, variableID string) (WorkspaceVariable, error) {
	response, err := c.rpc.DeleteVariable(ctx, connect.NewRequest(&pb.DeleteVariableRequest{WorkspaceId: c.workspaceID, VariableId: variableID}))
	if err != nil {
		return WorkspaceVariable{}, workspaceVariableError(err)
	}
	return variable(response.Msg.Variable)
}

func (c *Variables) List(ctx context.Context, options VariablePageOptions) (VariablePage, error) {
	availability, err := variableAvailability(options.Availability, options.Repository)
	if err != nil {
		return VariablePage{}, err
	}
	response, err := c.rpc.ListVariables(ctx, connect.NewRequest(&pb.ListVariablesRequest{WorkspaceId: c.workspaceID, PageSize: options.PageSize,
		Cursor: options.Cursor, Availability: availability, Repository: options.Repository}))
	if err != nil {
		return VariablePage{}, workspaceVariableError(err)
	}
	page := VariablePage{NextCursor: response.Msg.NextCursor, Variables: make([]WorkspaceVariable, 0, len(response.Msg.Variables))}
	for _, v := range response.Msg.Variables {
		item, err := variable(v)
		if err != nil {
			return VariablePage{}, err
		}
		page.Variables = append(page.Variables, item)
	}
	return page, nil
}

// ListRepositories lists the connected repositories a variable can be limited to, as Secrets.ListRepositories does.
func (c *Variables) ListRepositories(ctx context.Context, options SecretRepositoryPageOptions) (SecretRepositoryPage, error) {
	response, err := c.secrets.ListSecretRepositories(ctx, connect.NewRequest(&pb.ListSecretRepositoriesRequest{WorkspaceId: c.workspaceID,
		PageSize: options.PageSize, Cursor: options.Cursor, Search: options.Search}))
	if err != nil {
		return SecretRepositoryPage{}, workspaceVariableError(err)
	}
	page := SecretRepositoryPage{NextCursor: response.Msg.NextCursor, Repositories: make([]string, 0, len(response.Msg.Repositories))}
	for _, repository := range response.Msg.Repositories {
		page.Repositories = append(page.Repositories, repository.FullName)
	}
	return page, nil
}
