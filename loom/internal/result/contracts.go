package result

import "github.com/ningzio/agent-todo/loom/model"

// These matrices keep immutable Result outcomes separate from mutable artifact
// validation and upload records per v4.1 §3/§7 and P0-1 §2.4.
var (
	resultMatrix   = mustMatrix(model.AllResultStatuses(), nil)
	artifactMatrix = mustMatrix(model.AllArtifactStatuses(), map[model.ArtifactStatus][]model.ArtifactStatus{
		model.ArtifactStatusPending:     {model.ArtifactStatusVerified, model.ArtifactStatusQuarantined, model.ArtifactStatusRetired},
		model.ArtifactStatusVerified:    {model.ArtifactStatusQuarantined, model.ArtifactStatusRetired},
		model.ArtifactStatusQuarantined: {model.ArtifactStatusRetired},
	})
	blobUploadMatrix = mustMatrix(model.AllBlobUploadStatuses(), map[model.BlobUploadStatus][]model.BlobUploadStatus{
		model.BlobUploadStatusOpen: {model.BlobUploadStatusCompleted, model.BlobUploadStatusAborted, model.BlobUploadStatusExpired},
	})
)

func mustMatrix[T ~string](states []T, edges map[T][]T) *model.TransitionMatrix[T] {
	matrix, err := model.NewTransitionMatrix(states, edges)
	if err != nil {
		panic(err)
	}
	return matrix
}

// ResultTransitionMatrix documents Result status immutability with no outgoing edges.
func ResultTransitionMatrix() *model.TransitionMatrix[model.ResultStatus] { return resultMatrix.View() }

// ArtifactTransitionMatrix returns the immutable artifact validation lookup.
func ArtifactTransitionMatrix() *model.TransitionMatrix[model.ArtifactStatus] {
	return artifactMatrix.View()
}

// BlobUploadTransitionMatrix returns the immutable upload lifecycle lookup.
func BlobUploadTransitionMatrix() *model.TransitionMatrix[model.BlobUploadStatus] {
	return blobUploadMatrix.View()
}

// CheckResultTransition rejects mutation of an already-published Result status.
func CheckResultTransition(from, to model.ResultStatus) error { return resultMatrix.Check(from, to) }

// CheckArtifactTransition validates an artifact status change.
func CheckArtifactTransition(from, to model.ArtifactStatus) error {
	return artifactMatrix.Check(from, to)
}

// CheckBlobUploadTransition validates a blob-upload status change.
func CheckBlobUploadTransition(from, to model.BlobUploadStatus) error {
	return blobUploadMatrix.Check(from, to)
}
