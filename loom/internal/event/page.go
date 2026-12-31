package event

import "github.com/ningzio/agent-todo/loom/model"

type (
	TaskView struct {
		Revision, Fence int64
		Status, Result  string
	}
	Position struct {
		Owner, Task     model.ID
		Epoch           string
		Fence, Sequence int64
	}
	Notice struct {
		ID       model.ID
		Sequence int64
		Kind     string
	}
	Page struct {
		View   TaskView
		Next   Position
		Events []Notice
	}
)
