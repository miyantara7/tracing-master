package interfaces

import (
	"encoding/json"
	"net/http"
	"path/filepath"
	"strings"

	"go.opentelemetry.io/otel/trace"

	loggerInterfaces "github.com/miyantara7/logger-master/interfaces"
)

var DefaultAllowLogging = []string{
	"application/grpc",
	"application/grpc-web",
	"application/grpc-web-text",
	"application/json",
	"application/xml",
	"application/rabbitmq",
	"application/kafka",
}

type Option struct {
	Name               string                  `yaml:"-" json:"-"`
	Config             TracingConfig           `yaml:"config" json:"config"`
	AllowLogging       []string                `yaml:"allowLogging" json:"allowLogging"`
	Logger             loggerInterfaces.Logger `yaml:"-" json:"-"`
	IsValid            func(string) bool       `yaml:"-" json:"-"`
	PrintOperation     bool                    `yaml:"printOperation" json:"printOperation"`
	Provider           Provider                `yaml:"-" json:"-"`
	EncryptSpanLog     bool                    `yaml:"encryptSpanLog" json:"encryptSpanLog"`
	EncryptionProvider EncryptionProvider      `yaml:"-" json:"-"`
}

type TracingMessage struct {
	SpanName string
}

type ErrorDetails struct {
	Msg   interface{} `json:"msg"`
	Stack interface{} `json:"stack"`
}

type ModulesTraceId struct {
	Jaeger string
	Apm    string
}

func ErrorStack(msg interface{}, stack interface{}) []byte {
	if dat, err := json.Marshal(ErrorDetails{
		Msg:   msg,
		Stack: stack,
	}); err == nil {
		return dat
	}

	return nil
}

type InteractionOptionType int

const (
	InteractionOptionTypeName InteractionOptionType = iota + 1
	InteractionOptionTypeRequest
	InteractionOptionTypeType
	InteractionOptionTypeError
	InteractionOptionTypeKind
)

type SpanKind int

const (
	SpanKindDefault SpanKind = iota
	SpanKindInternal
	SpanKindServer
	SpanKindClient
	SpanKindProducer
	SpanKindConsumer
)

type InteractionName struct {
	name string
}

func NewInteractionName(name string) InteractionOption {
	return &InteractionName{name: name}
}

func (c *InteractionName) Type() InteractionOptionType {
	return InteractionOptionTypeName
}

func (c *InteractionName) Value() interface{} {
	return c.name
}

func GetInteractionName(opts []InteractionOption) (name string) {
	for _, s := range opts {
		if s.Type() == InteractionOptionTypeName {
			if v, ok := s.Value().(string); ok {
				return v
			}
		}
	}

	return filepath.Base(loggerInterfaces.GetCaller(4).FName)
}

func GetInteractionKind(opts []InteractionOption) (kind trace.SpanKind) {
	for _, s := range opts {
		if s.Type() == InteractionOptionTypeKind {
			if v, ok := s.Value().(SpanKind); ok {
				return trace.SpanKind(v)
			}
		}
	}

	return trace.SpanKindServer
}

func InteractionKindServerToString(kind trace.SpanKind) string {
	switch kind {
	case trace.SpanKindInternal:
		return "internal"
	case trace.SpanKindServer:
		return "server"
	case trace.SpanKindClient:
		return "client"
	case trace.SpanKindProducer:
		return "producer"
	case trace.SpanKindConsumer:
		return "consumer"
	}
	return "unspecified"
}

type InteractionRequest struct {
	request *http.Request
}

func NewInteractionRequest(request *http.Request) InteractionOption {
	return &InteractionRequest{request: request}
}

func (c *InteractionRequest) Type() InteractionOptionType {
	return InteractionOptionTypeRequest
}

func (c *InteractionRequest) Value() interface{} {
	return c.request
}

func GetInteractionRequest(opts []InteractionOption) (value *http.Request) {
	for _, s := range opts {
		if s.Type() == InteractionOptionTypeRequest {
			if v, ok := s.Value().(*http.Request); ok {
				return v
			}
		}
	}
	return value
}

type InteractionKind struct {
	kind SpanKind
}

func (c *InteractionKind) Type() InteractionOptionType {
	return InteractionOptionTypeKind
}

func (c *InteractionKind) Value() interface{} {
	return c.kind
}

func NewInteractionKind(kind SpanKind) InteractionOption {
	return &InteractionKind{kind: kind}
}

type InteractionTypeType struct {
	name string
}

func NewInteractionTypeType(name string) InteractionOption {
	return &InteractionTypeType{name: name}
}

func (c *InteractionTypeType) Type() InteractionOptionType {
	return InteractionOptionTypeType
}

func (c *InteractionTypeType) Value() interface{} {
	return c.name
}

func GetInteractionTypeType(opts []InteractionOption) (name string) {
	for _, s := range opts {
		if s.Type() == InteractionOptionTypeType {
			if v, ok := s.Value().(string); ok {
				return v
			}
		}
	}

	return filepath.Base(loggerInterfaces.GetCaller(4).FName)
}

type InteractionError struct {
	name error
}

func NewInteractionError(name error) InteractionOption {
	return &InteractionError{name: name}
}

func (c *InteractionError) Type() InteractionOptionType {
	return InteractionOptionTypeError
}

func (c *InteractionError) Value() interface{} {
	return c.name
}

func GetInteractionError(opts []InteractionOption) (name error) {
	for _, s := range opts {
		if s.Type() == InteractionOptionTypeError {
			if v, ok := s.Value().(error); ok {
				return v
			}
		}
	}

	return nil
}

type ContextSpan string

const ContextRootSpan ContextSpan = "rootSpan"

type DefaultMsgFormat struct {
	File string      `json:"file"`
	Line int         `json:"line"`
	Data interface{} `json:"data"`
}

type Provider int

const (
	ProviderJaeger Provider = iota + 1
	ProviderDatadog
)

func GetProviderFromString(pr string) Provider {
	switch strings.ToLower(pr) {
	case "datadog":
		return ProviderDatadog
	case "jaeger":
		return ProviderJaeger
	}
	return 0
}

type DefaultLogSpanSave struct {
	RequestHeader   bool
	RequestBody     bool
	ResponseHeader  bool
	ResponseBody    bool
	MaxBodyLogSize  int64
	EnableAccessLog bool
	LogRequest      bool
}

func ParsingConfigCli(logger loggerInterfaces.Logger, name string, opt TracingConfigCli) Option {
	cfg := opt.Option
	cfg.Logger = logger
	cfg.Name = name
	if len(cfg.AllowLogging) == 0 {
		cfg.AllowLogging = []string{"*"}
	}
	cfg.Provider = GetProviderFromString(opt.Provider)
	if cfg.Provider == 0 {
		logger.Warning("Tracing provider not found or not set, set to jaeger or datadog")
	}
	return cfg
}
