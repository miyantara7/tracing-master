package interfaces

import (
	"context"
)

// Tracing modules interface, using for dynamic modules
type Tracing interface {
	New() Tracing
	Init(Option)
	GetConfig() Option
	Closing() (err error)
	GetFormattedTraceID(ctx context.Context) (id string)
	InjectRootData(ctx context.Context, key string, data interface{}, opts ...InteractionOption)
	Operation(ctx context.Context, opts ...InteractionOption) Interaction
	GrpcOperation(ctx context.Context, metadata map[string]string, opts ...InteractionOption) Interaction
}

type InteractionOption interface {
	Type() InteractionOptionType
	Value() interface{}
}

type Interaction interface {
	OutgoingContext() context.Context
	IncomingContext() context.Context
	SetLog(key string, val interface{})
	SetTagString(key, value string)
	SetTagBool(key string, value bool)
	SetTagInt(key string, value int)
	Error(error)
	Fatal()
	StatusOK(des string)
	Finish()
}

type TracingProvider interface {
	Setup() error
	Closing() error
	InjectRootData(ctx context.Context, key string, data interface{}, opts ...InteractionOption)
	Operation(ctx context.Context, opts ...InteractionOption) Interaction
	GetFormattedTraceID(ctx context.Context) (id string)
}

type EncryptionProvider interface {
	Encrypt(data []byte) (meta string, res []byte, err error)
	Decrypt(meta string, data []byte) (res []byte, err error)
}
