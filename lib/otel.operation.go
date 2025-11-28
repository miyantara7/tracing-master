package lib

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"runtime"
	"strconv"
	"strings"

	gUtils "github.com/miyantara7/utils-master/grpc"
	"github.com/miyantara7/utils-master/parsing"

	loggerInterfaces "github.com/miyantara7/logger-master/interfaces"

	"github.com/miyantara7/tracing-master/interfaces"

	"go.opentelemetry.io/contrib/instrumentation/net/http/httptrace/otelhttptrace"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc/metadata"
)

const MaxSpanSize = 1000 * 50

type OpenTelemetryOperation struct {
	env         string
	name        string
	types       string
	option      interfaces.Option
	storage     *Storages
	context     context.Context
	contentType string
	isSaving    bool
	span        trace.Span
	haveError   bool
	fatalError  bool
	request     *http.Request
	serviceName string
}

func NewOpenTelemetryOperation(env, serviceName string, ctx context.Context, option interfaces.Option, storage *Storages, pbr propagation.TextMapPropagator, tracer trace.Tracer, opts ...interfaces.InteractionOption) interfaces.Interaction {
	request := interfaces.GetInteractionRequest(opts)
	op := &OpenTelemetryOperation{
		env:         env,
		serviceName: serviceName,
		option:      option,
		storage:     storage,
		name:        interfaces.GetInteractionName(opts),
		contentType: GetContentType(ctx, request),
		types:       interfaces.GetInteractionTypeType(opts),
	}

	if !option.IsValid(op.contentType) {
		return op
	}

	pbr.Extract(ctx, propagation.HeaderCarrier{})

	var span trace.SpanContext
	parentId, _ := GetID(ctx)
	lns := strings.Split(parentId, "-")
	if len(lns) == 4 {
		traceId := lns[1]
		spanId := lns[2]
		if trId, err := trace.TraceIDFromHex(traceId); err == nil {
			if spId, err := trace.SpanIDFromHex(spanId); err == nil {
				if trId.IsValid() && spId.IsValid() {
					span = trace.NewSpanContext(trace.SpanContextConfig{
						TraceID: trId,
						SpanID:  spId,
					})
				}
			}
		}
	}

	var spanCtx context.Context
	kind := interfaces.GetInteractionKind(opts)
	spanCtx, op.span = tracer.Start(trace.ContextWithSpanContext(ctx, span), op.name,
		trace.WithSpanKind(kind))
	req := &http.Request{Header: http.Header{}}
	otelhttptrace.Inject(spanCtx, req)
	currentId := req.Header.Get("Traceparent")

	if op.option.Provider == interfaces.ProviderDatadog {
		op.SetTagString("span.kind", interfaces.InteractionKindServerToString(kind))
	}

	mm := gUtils.ExtractIncoming(ctx)
	mm.Set("Traceparent", currentId)
	op.context = metadata.NewIncomingContext(ctx, metadata.MD(mm))
	if request != nil {
		request.Header.Set("Traceparent", currentId)
		op.SetTagString("runtime", runtime.Version())
		reqId := mm.Get("x-request-id")
		if len(reqId) != 0 {
			op.SetTagString("request-id", reqId)
		}
		remoteAddr := mm.Get("x-remote-address")
		if len(remoteAddr) != 0 {
			op.SetTagString("remote-address", remoteAddr)
		}
		uuidV := mm.Get("uuid")
		if len(uuidV) != 0 {
			op.SetTagString("uuid", uuidV)
		}
		op.SetTagString("http.method", request.Method)
		op.SetTagString("http.version", request.Proto)
		op.SetTagString("http.useragent", request.UserAgent())

		op.Save(request)
	}

	if option.PrintOperation {
		option.Logger.Trace("Start operation %s:%s (%s)",
			op.span.SpanContext().TraceID().String(),
			op.span.SpanContext().SpanID().String(), op.name)
	}

	op.SetDefaultLogs(5)
	return op
}

func (c *OpenTelemetryOperation) SetDefaultLogs(skip int) {
	if c.option.Provider != interfaces.ProviderDatadog {
		if c.span != nil {
			caller := loggerInterfaces.GetCaller(skip)
			c.span.AddEvent("Caller",
				trace.WithAttributes(attribute.Key("Payload").String(caller.String())))
		}
	}

	if len(c.types) != 0 {
		c.SetTagString("component", c.types)
	}

}

func (c *OpenTelemetryOperation) SetTagString(key, value string) {
	if c.span != nil {
		c.span.SetAttributes(attribute.Key(key).String(value))
	}
}

func (c *OpenTelemetryOperation) SetTagBool(key string, value bool) {
	if c.span != nil {
		c.span.SetAttributes(attribute.Key(key).Bool(value))
	}
}

func (c *OpenTelemetryOperation) SetTagInt(key string, value int) {
	if c.span != nil {
		c.span.SetAttributes(attribute.Key(key).Int(value))
	}
}

func (c *OpenTelemetryOperation) SetLog(key string, val interface{}) {
	if !c.option.IsValid(c.contentType) {
		return
	}

	if c.span != nil {
		value := val
		if v, ok := val.(string); ok {
			var vv map[string]interface{}
			if err := json.Unmarshal([]byte(v), &vv); err == nil {
				value = vv
			}
		}

		caller := loggerInterfaces.GetCaller(4)
		if c.option.EncryptSpanLog {
			if c.option.EncryptionProvider != nil {
				vs, _ := json.Marshal(value)
				if meta, val, err := c.option.EncryptionProvider.Encrypt(vs); err == nil {
					value = "encrypted::" + meta + "::" + base64.StdEncoding.EncodeToString(val)
				} else {
					if c.option.Logger != nil {
						c.option.Logger.Error("Error on encrypt span log: %s", err.Error())
					}
				}
			}
		}

		if c.option.Provider != interfaces.ProviderDatadog {
			msg := interfaces.DefaultMsgFormat{
				File: caller.File,
				Line: caller.Line,
				Data: value,
			}
			v, _ := json.Marshal(msg)
			if len(v) > MaxSpanSize {
				curSize := parsing.ByteCountSI(int64(len(v)))
				msg = interfaces.DefaultMsgFormat{
					File: caller.File,
					Line: caller.Line,
					Data: fmt.Sprintf("Data to big, max size %s, current size %s", parsing.ByteCountSI(int64(MaxSpanSize)), curSize),
				}
				v, _ = json.Marshal(msg)
			}

			c.span.AddEvent(key,
				trace.WithAttributes(attribute.Key("Payload").String(string(v))))
		}

		if c.option.Provider == interfaces.ProviderDatadog {
			if c.option.Logger != nil {
				v, _ := json.Marshal(map[string]interface{}{"data": value})
				if len(v) > MaxSpanSize {
					curSize := parsing.ByteCountSI(int64(len(v)))
					v, _ = json.Marshal(map[string]interface{}{"data": fmt.Sprintf("Data to big, max size %s, current size %s", parsing.ByteCountSI(int64(MaxSpanSize)), curSize)})
				}

				c.option.Logger.SendDataDogTraceLog(&loggerInterfaces.DatadogTraceLog{
					ServiceName: c.serviceName,
					TraceID:     ConvertTraceIDToDatadogFormat(c.span.SpanContext().TraceID().String()),
					SpanID:      ConvertTraceIDToDatadogFormat(c.span.SpanContext().SpanID().String()),
					Msg:         string(v),
					Key:         key,
					Level:       loggerInterfaces.LogLevelDebug,
					Env:         c.env,
					Caller:      fmt.Sprintf("%s:%d", caller.File, caller.Line),
					Operation:   c.name,
				})
			}
		}

	}

}

func (c *OpenTelemetryOperation) OutgoingContext() context.Context {
	if c.context == nil {
		return context.Background()
	}
	return c.context
}

func (c *OpenTelemetryOperation) IncomingContext() context.Context {
	if c.context == nil {
		return context.Background()
	}
	return c.context
}

func (c *OpenTelemetryOperation) Fatal() {
	c.SetTagBool("panic", true)
	c.SetTagBool("fatal", true)
	c.fatalError = true
}

func (c *OpenTelemetryOperation) Error(err error) {
	if c.span != nil {
		if err != nil {
			caller := loggerInterfaces.GetCaller(3)
			msg := interfaces.DefaultMsgFormat{
				File: caller.File,
				Line: caller.Line,
				Data: err.Error(),
			}

			level := loggerInterfaces.LogLevelError
			if c.fatalError {
				level = loggerInterfaces.LogLevelFatal
			}

			if c.option.Provider != interfaces.ProviderDatadog {
				jj, _ := json.Marshal(msg)
				c.span.SetStatus(codes.Error, string(jj))
			}

			if c.option.Provider == interfaces.ProviderDatadog {
				c.span.SetStatus(codes.Error, err.Error())
				if c.option.Logger != nil {
					v, _ := json.Marshal(map[string]interface{}{"data": err.Error()})
					c.option.Logger.SendDataDogTraceLog(&loggerInterfaces.DatadogTraceLog{
						ServiceName: c.serviceName,
						TraceID:     ConvertTraceIDToDatadogFormat(c.span.SpanContext().TraceID().String()),
						SpanID:      ConvertTraceIDToDatadogFormat(c.span.SpanContext().SpanID().String()),
						Msg:         string(v),
						Key:         "Error",
						Level:       level,
						Env:         c.env,
						Caller:      fmt.Sprintf("%s:%d", caller.File, caller.Line),
						Operation:   c.name,
					})
				}
			}

			c.haveError = true
		}
	}
}

func (c *OpenTelemetryOperation) StatusOK(des string) {
	if c.span != nil {
		c.span.SetStatus(codes.Ok, des)
	}
}

func (c *OpenTelemetryOperation) Finish() {

	if !c.option.IsValid(c.contentType) {
		return
	}

	if c.request != nil {
		if c.option.Provider == interfaces.ProviderDatadog {
			statusCode := c.request.Header.Get("Status-Code")
			if len(statusCode) != 0 {
				value, err := strconv.Atoi(statusCode)
				if err == nil {
					c.span.SetAttributes(attribute.Key("http.status_code").Int(value))
				}

			}
			rName := c.request.Header.Get("x-router-name")
			if len(rName) != 0 {
				c.span.SetAttributes(attribute.Key("http.route").String(rName))
				if gUtils.IsGrpcRequest(c.request) {
					c.span.SetAttributes(attribute.Key("grpc.method").String(rName))
				}
			}

		}
	}

	if c.span != nil {
		if !c.haveError {
			c.StatusOK("OK")
		}
		c.span.End()
		if c.option.PrintOperation {
			c.option.Logger.Trace("Finish operation %s:%s (%s)",
				c.span.SpanContext().TraceID().String(),
				c.span.SpanContext().SpanID().String(), c.name)
		}
	}

	if c.isSaving {
		if c.span != nil {
			c.storage.Delete(c.span.SpanContext().TraceID().String())
			c.storage.Delete(c.span.SpanContext().SpanID().String())
		}
	}

}

func (c *OpenTelemetryOperation) Save(request *http.Request) {
	if !c.option.IsValid(c.contentType) {
		return
	}
	id := c.span.SpanContext().TraceID().String()
	c.isSaving = true
	request.Header.Set("Trace-Id", id)
	c.request = request
	c.storage.Store(id, c)
}
