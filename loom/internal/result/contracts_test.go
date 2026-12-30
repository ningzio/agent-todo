package result

import (
	"errors"
	"testing"

	"github.com/ningzio/agent-todo/loom/model"
)

func assertMatrixExhaustive[T ~string](t *testing.T, matrix *model.TransitionMatrix[T], edges map[T][]T) {
	t.Helper()
	want := make(map[[2]T]bool)
	for from, targets := range edges {
		for _, to := range targets {
			want[[2]T{from, to}] = true
		}
	}
	for _, from := range matrix.States() {
		for _, to := range matrix.States() {
			pair := [2]T{from, to}
			if matrix.Allows(from, to) != want[pair] {
				t.Errorf("transition %q -> %q has wrong matrix value", from, to)
			}
			err := matrix.Check(from, to)
			if want[pair] && err != nil {
				t.Errorf("legal transition %q -> %q returned %v", from, to, err)
			}
			if !want[pair] {
				var appError model.AppError
				if !errors.As(err, &appError) || appError.Code != model.ErrorConflict {
					t.Errorf("illegal transition %q -> %q error=%v, want conflict", from, to, err)
				}
			}
		}
	}
}

func TestResultArtifactAndUploadMatricesExhaustive(t *testing.T) {
	assertMatrixExhaustive(t, ResultTransitionMatrix(), nil)
	assertMatrixExhaustive(t, ArtifactTransitionMatrix(), map[model.ArtifactStatus][]model.ArtifactStatus{
		model.ArtifactStatusPending:     {model.ArtifactStatusVerified, model.ArtifactStatusQuarantined, model.ArtifactStatusRetired},
		model.ArtifactStatusVerified:    {model.ArtifactStatusQuarantined, model.ArtifactStatusRetired},
		model.ArtifactStatusQuarantined: {model.ArtifactStatusRetired},
	})
	assertMatrixExhaustive(t, BlobUploadTransitionMatrix(), map[model.BlobUploadStatus][]model.BlobUploadStatus{
		model.BlobUploadStatusOpen: {model.BlobUploadStatusCompleted, model.BlobUploadStatusAborted, model.BlobUploadStatusExpired},
	})
}
