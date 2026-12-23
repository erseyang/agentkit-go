package agenttest

import (
	"testing"

	"go.qbxhub.com/agentkit-go/core/approval"
	"go.qbxhub.com/agentkit-go/core/conversation"
	"go.qbxhub.com/agentkit-go/core/run"
)

func TestMemoryRepositories(t *testing.T) {
	t.Run("Runs", RunRepositoryContract{Repo: run.NewMemoryRepository()}.Run)
	t.Run("Approvals", ApprovalRepositoryContract{Repo: approval.NewMemoryRepository()}.Run)
	t.Run("Sessions", SessionRepositoryContract{Repo: conversation.NewMemorySessionRepository()}.Run)
	t.Run("Events", EventSinkContract{Sink: run.NewMemoryEventSink()}.Run)
}
