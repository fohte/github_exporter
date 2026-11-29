//go:build sqlite

package store

import (
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/google/go-github/v84/github"
	"github.com/jmoiron/sqlx"
)

func TestWorkflowRunEventClosesPreparedStatement(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })

	handle := sqlx.NewDb(db, "sqlmock")
	mock.ExpectPrepare(`(?s)SELECT\s+identifier,\s+updated_at\s+FROM\s+workflow_runs`).
		WillBeClosed().
		ExpectQuery().
		WillReturnRows(sqlmock.NewRows([]string{"identifier", "updated_at"}).AddRow(1, 1))
	mock.ExpectExec(`(?s)UPDATE\s+workflow_runs`).WillReturnResult(sqlmock.NewResult(0, 1))

	now := time.Now()
	event := &github.WorkflowRunEvent{
		Repo: &github.Repository{
			Name:  testPointer("sample-repo"),
			Owner: &github.User{Login: testPointer("example-org")},
		},
		WorkflowRun: &github.WorkflowRun{
			ID:           testPointer(int64(1)),
			WorkflowID:   testPointer(int64(2)),
			RunNumber:    testPointer(3),
			RunAttempt:   testPointer(1),
			UpdatedAt:    &github.Timestamp{Time: now},
			CreatedAt:    &github.Timestamp{Time: now},
			RunStartedAt: &github.Timestamp{Time: now},
			Status:       testPointer("in_progress"),
		},
	}

	if err := (&sqliteStore{handle: handle}).StoreWorkflowRunEvent(event); err != nil {
		t.Fatal(err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}

func TestWorkflowJobEventClosesPreparedStatement(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })

	handle := sqlx.NewDb(db, "sqlmock")
	mock.ExpectPrepare(`(?s)SELECT\s+identifier\s+FROM\s+workflow_jobs`).
		WillBeClosed().
		ExpectQuery().
		WillReturnRows(sqlmock.NewRows([]string{"identifier"}).AddRow(1))
	mock.ExpectExec(`(?s)UPDATE\s+workflow_jobs`).WillReturnResult(sqlmock.NewResult(0, 1))

	now := time.Now()
	event := &github.WorkflowJobEvent{
		Repo: &github.Repository{
			Name:  testPointer("sample-repo"),
			Owner: &github.User{Login: testPointer("example-org")},
		},
		WorkflowJob: &github.WorkflowJob{
			ID:         testPointer(int64(1)),
			RunID:      testPointer(int64(2)),
			RunAttempt: testPointer(int64(1)),
			CreatedAt:  &github.Timestamp{Time: now},
			StartedAt:  &github.Timestamp{Time: now},
			Status:     testPointer("in_progress"),
		},
	}

	if err := (&sqliteStore{handle: handle}).StoreWorkflowJobEvent(event); err != nil {
		t.Fatal(err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}
