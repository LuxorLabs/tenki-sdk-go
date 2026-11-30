package workspace

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	pb "go.luxor.ai/sandbox/internal/proto/tenki/cloud/workspace/v1beta1"
	rpc "go.luxor.ai/sandbox/internal/proto/tenki/cloud/workspace/v1beta1/workspacev1beta1connect"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

var variableCreatedAt = time.Date(2026, 11, 26, 8, 0, 0, 0, time.UTC)

// variablesServer records requests and answers for one variable, like the engine.
type variablesServer struct {
	rpc.UnimplementedWorkspaceVariablesServiceHandler
	rpc.UnimplementedWorkspaceSecretsServiceHandler
	requests      []proto.Message
	authorization string
	// err fails CreateVariable and ListSecretRepositories.
	err error
}

func (s *variablesServer) CreateVariable(_ context.Context, r *connect.Request[pb.CreateVariableRequest]) (*connect.Response[pb.CreateVariableResponse], error) {
	s.requests = append(s.requests, r.Msg)
	s.authorization = r.Header().Get("Authorization")
	if s.err != nil {
		return nil, s.err
	}
	return connect.NewResponse(&pb.CreateVariableResponse{Variable: &pb.Variable{Id: "variable-1", WorkspaceId: r.Msg.WorkspaceId,
		Name: r.Msg.Name, Value: r.Msg.Value, Repository: r.Msg.Repository, Description: r.Msg.Description,
		CreatedAt: timestamppb.New(variableCreatedAt)}}), nil
}

func (s *variablesServer) UpdateVariable(_ context.Context, r *connect.Request[pb.UpdateVariableRequest]) (*connect.Response[pb.UpdateVariableResponse], error) {
	s.requests = append(s.requests, r.Msg)
	return connect.NewResponse(&pb.UpdateVariableResponse{Variable: &pb.Variable{Id: r.Msg.VariableId, WorkspaceId: r.Msg.WorkspaceId, Name: "API_URL", Value: r.Msg.GetValue()}}), nil
}

func (s *variablesServer) GetVariable(_ context.Context, r *connect.Request[pb.GetVariableRequest]) (*connect.Response[pb.GetVariableResponse], error) {
	s.requests = append(s.requests, r.Msg)
	return connect.NewResponse(&pb.GetVariableResponse{Variable: &pb.Variable{Id: r.Msg.VariableId, Name: "API_URL", Value: "a"}}), nil
}

func (s *variablesServer) DeleteVariable(_ context.Context, r *connect.Request[pb.DeleteVariableRequest]) (*connect.Response[pb.DeleteVariableResponse], error) {
	s.requests = append(s.requests, r.Msg)
	return connect.NewResponse(&pb.DeleteVariableResponse{Variable: &pb.Variable{Id: r.Msg.VariableId, Name: "API_URL", Value: "a"}}), nil
}

func (s *variablesServer) ListVariables(_ context.Context, r *connect.Request[pb.ListVariablesRequest]) (*connect.Response[pb.ListVariablesResponse], error) {
	s.requests = append(s.requests, r.Msg)
	if r.Msg.PageSize == 100 {
		// The largest page: 100 variables of 64 KiB.
		full := make([]*pb.Variable, 100)
		for i := range full {
			full[i] = &pb.Variable{Id: fmt.Sprintf("variable-%d", i), Value: strings.Repeat("x", 64<<10)}
		}
		return connect.NewResponse(&pb.ListVariablesResponse{Variables: full}), nil
	}
	return connect.NewResponse(&pb.ListVariablesResponse{Variables: []*pb.Variable{{Id: "variable-1", Name: "API_URL", Value: "b", Repository: "acme/web"}},
		NextCursor: "next"}), nil
}

func (s *variablesServer) ListSecretRepositories(_ context.Context, r *connect.Request[pb.ListSecretRepositoriesRequest]) (*connect.Response[pb.ListSecretRepositoriesResponse], error) {
	s.requests = append(s.requests, r.Msg)
	if s.err != nil {
		return nil, s.err
	}
	return connect.NewResponse(&pb.ListSecretRepositoriesResponse{Repositories: []*pb.SecretRepository{{FullName: "acme/api"}}, NextCursor: "acme/api"}), nil
}

func variablesClient(t *testing.T, s *variablesServer) *Variables {
	t.Helper()
	mux := http.NewServeMux()
	mux.Handle(rpc.NewWorkspaceVariablesServiceHandler(s))
	mux.Handle(rpc.NewWorkspaceSecretsServiceHandler(s))
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	client, err := NewWorkspaceClient(WorkspaceOptions{WorkspaceID: "workspace", AuthToken: "tk_test", BaseURL: server.URL, HTTPClient: server.Client()})
	if err != nil {
		t.Fatal(err)
	}
	return client.Variables
}

func TestVariablesCreate(t *testing.T) {
	s := &variablesServer{}
	variables := variablesClient(t, s)
	ctx := context.Background()

	scoped, err := variables.Create(ctx, "API_URL", "https://api.acme.dev", CreateVariableOptions{Repository: "acme/web", Description: "Staging API"})
	if err != nil {
		t.Fatal(err)
	}
	empty, err := variables.Create(ctx, "EMPTY", "", CreateVariableOptions{})
	if err != nil {
		t.Fatal(err)
	}

	want := []proto.Message{
		&pb.CreateVariableRequest{WorkspaceId: "workspace", Name: "API_URL", Value: "https://api.acme.dev", Repository: "acme/web", Description: "Staging API"},
		&pb.CreateVariableRequest{WorkspaceId: "workspace", Name: "EMPTY"},
	}
	assertRequests(t, s.requests, want)
	if s.authorization != "Bearer tk_test" {
		t.Fatalf("authorization = %q", s.authorization)
	}
	wantScoped := WorkspaceVariable{ID: "variable-1", WorkspaceID: "workspace", Name: "API_URL", Value: "https://api.acme.dev",
		Repository: "acme/web", Description: "Staging API", CreatedAt: &variableCreatedAt}
	if !reflect.DeepEqual(scoped, wantScoped) {
		t.Fatalf("scoped = %+v, want %+v", scoped, wantScoped)
	}
	if empty.Value != "" || empty.Repository != "" || empty.Description != "" {
		t.Fatalf("empty = %+v", empty)
	}
}

func TestVariablesUpdateSendsOnlyWhatIsSet(t *testing.T) {
	s := &variablesServer{}
	variables := variablesClient(t, s)
	ctx := context.Background()
	empty := ""

	updated, err := variables.Update(ctx, "variable-1", UpdateVariableOptions{Value: &empty})
	if err != nil || updated.ID != "variable-1" || updated.Value != "" {
		t.Fatalf("update = %+v, %v", updated, err)
	}
	for _, options := range []UpdateVariableOptions{
		{Description: &empty},
		{Repository: "acme/web"},
		{Availability: VariableAvailabilityWorkspace},
	} {
		if _, err := variables.Update(ctx, "variable-1", options); err != nil {
			t.Fatal(err)
		}
	}

	assertRequests(t, s.requests, []proto.Message{
		&pb.UpdateVariableRequest{WorkspaceId: "workspace", VariableId: "variable-1", Value: proto.String("")},
		&pb.UpdateVariableRequest{WorkspaceId: "workspace", VariableId: "variable-1", Description: proto.String("")},
		// A repository alone moves the variable there.
		&pb.UpdateVariableRequest{WorkspaceId: "workspace", VariableId: "variable-1",
			Availability: pb.VariableAvailability_VARIABLE_AVAILABILITY_REPOSITORY, Repository: "acme/web"},
		&pb.UpdateVariableRequest{WorkspaceId: "workspace", VariableId: "variable-1", Availability: pb.VariableAvailability_VARIABLE_AVAILABILITY_WORKSPACE},
	})
}

func TestVariablesRefuseMalformedScopeOrValueBeforeRequest(t *testing.T) {
	s := &variablesServer{}
	variables := variablesClient(t, s)
	ctx := context.Background()
	notUTF8 := string([]byte{'a', 0xff})

	for name, call := range map[string]func() error{
		"create repository": func() error {
			_, err := variables.Create(ctx, "API_URL", "x", CreateVariableOptions{Repository: "acme"})
			return err
		},
		"update workspace with repository": func() error {
			_, err := variables.Update(ctx, "variable-1", UpdateVariableOptions{Availability: VariableAvailabilityWorkspace, Repository: "acme/web"})
			return err
		},
		"update repository without one": func() error {
			_, err := variables.Update(ctx, "variable-1", UpdateVariableOptions{Availability: VariableAvailabilityRepository})
			return err
		},
		"list availability": func() error {
			_, err := variables.List(ctx, VariablePageOptions{Availability: "everywhere"})
			return err
		},
		"create value": func() error {
			_, err := variables.Create(ctx, "API_URL", notUTF8, CreateVariableOptions{})
			return err
		},
		"update value": func() error {
			_, err := variables.Update(ctx, "variable-1", UpdateVariableOptions{Value: &notUTF8})
			return err
		},
	} {
		if err := call(); err == nil {
			t.Errorf("%s: want an error", name)
		}
	}
	if len(s.requests) != 0 {
		t.Fatalf("sent %d requests", len(s.requests))
	}
}

func TestVariablesGetAndDeleteByID(t *testing.T) {
	s := &variablesServer{}
	variables := variablesClient(t, s)
	ctx := context.Background()

	got, err := variables.Get(ctx, "variable-1")
	if err != nil || got.ID != "variable-1" || got.Value != "a" {
		t.Fatalf("get = %+v, %v", got, err)
	}
	removed, err := variables.Delete(ctx, "variable-2")
	if err != nil || removed.ID != "variable-2" || removed.Name != "API_URL" {
		t.Fatalf("delete = %+v, %v", removed, err)
	}
	assertRequests(t, s.requests, []proto.Message{
		&pb.GetVariableRequest{WorkspaceId: "workspace", VariableId: "variable-1"},
		&pb.DeleteVariableRequest{WorkspaceId: "workspace", VariableId: "variable-2"},
	})
}

func TestVariablesListAndRepositories(t *testing.T) {
	s := &variablesServer{}
	variables := variablesClient(t, s)
	ctx := context.Background()

	page, err := variables.List(ctx, VariablePageOptions{PageSize: 2, Cursor: "current", Repository: "acme/web"})
	if err != nil {
		t.Fatal(err)
	}
	if want := (VariablePage{Variables: []WorkspaceVariable{{ID: "variable-1", Name: "API_URL", Value: "b", Repository: "acme/web"}}, NextCursor: "next"}); !reflect.DeepEqual(page, want) {
		t.Fatalf("page = %+v, want %+v", page, want)
	}
	if _, err := variables.List(ctx, VariablePageOptions{Availability: VariableAvailabilityWorkspace}); err != nil {
		t.Fatal(err)
	}
	repositories, err := variables.ListRepositories(ctx, SecretRepositoryPageOptions{SecretPageOptions: SecretPageOptions{PageSize: 1, Cursor: "acme/a"}, Search: "acme"})
	if err != nil {
		t.Fatal(err)
	}
	if want := (SecretRepositoryPage{Repositories: []string{"acme/api"}, NextCursor: "acme/api"}); !reflect.DeepEqual(repositories, want) {
		t.Fatalf("repositories = %+v, want %+v", repositories, want)
	}
	assertRequests(t, s.requests, []proto.Message{
		&pb.ListVariablesRequest{WorkspaceId: "workspace", PageSize: 2, Cursor: "current",
			Availability: pb.VariableAvailability_VARIABLE_AVAILABILITY_REPOSITORY, Repository: "acme/web"},
		&pb.ListVariablesRequest{WorkspaceId: "workspace", Availability: pb.VariableAvailability_VARIABLE_AVAILABILITY_WORKSPACE},
		&pb.ListSecretRepositoriesRequest{WorkspaceId: "workspace", PageSize: 1, Cursor: "acme/a", Search: "acme"},
	})
}

func TestVariablesListReceivesAFullPage(t *testing.T) {
	page, err := variablesClient(t, &variablesServer{}).List(context.Background(), VariablePageOptions{PageSize: 100})
	if err != nil {
		t.Fatal(err)
	}
	if len(page.Variables) != 100 || len(page.Variables[99].Value) != 64<<10 {
		t.Fatalf("got %d variables", len(page.Variables))
	}
}

func TestVariablesErrorsKeepServerStatus(t *testing.T) {
	exists := "a variable with this name already exists in this workspace or repository"
	s := &variablesServer{err: connect.NewError(connect.CodeAlreadyExists, errors.New(exists))}
	variables := variablesClient(t, s)
	ctx := context.Background()

	_, err := variables.Create(ctx, "api_url", "x", CreateVariableOptions{})
	var verr *WorkspaceVariableError
	if !errors.As(err, &verr) || verr.Code != connect.CodeAlreadyExists || err.Error() != "already_exists: "+exists {
		t.Fatalf("create error = %v", err)
	}
	_, err = variables.ListRepositories(ctx, SecretRepositoryPageOptions{})
	if !errors.As(err, &verr) || verr.Code != connect.CodeAlreadyExists {
		t.Fatalf("listRepositories error = %v", err)
	}
}

func assertRequests(t *testing.T, got, want []proto.Message) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("got %d requests, want %d: %v", len(got), len(want), got)
	}
	for i := range want {
		if !proto.Equal(got[i], want[i]) {
			t.Fatalf("request %d = %v, want %v", i, got[i], want[i])
		}
	}
}
