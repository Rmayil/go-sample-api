package trace

import (
	"time"
)

type Ids struct {
	Ids []string `json:"traceIds"`
}

type Attribute struct {
	Key   string `json:"key"`
	Value string `json:"value"`
}

type Attributes []struct {
	Key   string `json:"key"`
	Value string `json:"value"`
}

type Trace struct {
	ID         string     `json:"id"`
	Attributes Attributes `json:"attributes"`
	Timestamp  time.Time  `json:"timestamp"`
}

type NewTrace struct {
	ID         string     `json:"id" validate:"required"`
	Attributes Attributes `json:"attributes" validate:"required"`
	Timestamp  int64      `json:"timestamp" validate:"required"`
}
