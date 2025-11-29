package lib

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"

	"go.opentelemetry.io/contrib/instrumentation/net/http/httptrace/otelhttptrace"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	loggerInterfaces "github.com/miyantara7/logger-master/interfaces"
	"github.com/miyantara7/tracing-master/interfaces"
	grpcUtil "github.com/miyantara7/utils-master/grpc"
	"github.com/miyantara7/utils-master/parsing"
)

// MaxSpanSize guards how big payload we attach to spans
const MaxSpanSize = 1000 * 50

// OpenTelemetryOperation represents a single interaction/span wrapper that also can log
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

	// explicit log type for this operation (optional).
	// Accepted values: "LOG", "APM", "ACCESS", "AUDIT"
	logType string
}

// NewOpenTelemetryOperation creates a new OpenTelemetryOperation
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

	// NEW (minimal, non-invasive): auto-set log type so operation is ready to use immediately.
	// This uses existing autoDetectLogType() helper.
	op.logType = op.autoDetectLogType()

	// allow logging content types
	if !option.IsValid(op.contentType) {
		// return op with nil span; callers should handle nil-ops gracefully
		return op
	}

	// Extract parent trace if present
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
	// inject new traceparent into outgoing context
	req := &http.Request{Header: http.Header{}}
	otelhttptrace.Inject(spanCtx, req)
	currentId := req.Header.Get("Traceparent")

	// provider-specific tag
	if op.option.Provider == interfaces.ProviderDatadog {
		op.SetTagString("span.kind", interfaces.InteractionKindServerToString(kind))
	}

	// set Traceparent header into incoming metadata and original request
	mm := grpcUtil.ExtractIncoming(ctx)
	mm.Set("Traceparent", currentId)
	op.context = mm.ToOutgoing(ctx) // wrapper to produce metadata.NewIncomingContext
	if request != nil {
		request.Header.Set("Traceparent", currentId)
		op.SetTagString("runtime", "") // optional runtime info; adjust per your needs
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
		if option.Logger != nil {
			option.Logger.Trace("Start operation %s:%s (%s)",
				op.span.SpanContext().TraceID().String(),
				op.span.SpanContext().SpanID().String(), op.name)
		}
	}

	op.SetDefaultLogs(5)
	return op
}

// SetDefaultLogs adds a default event containing caller info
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

// SetTagString sets an attribute on span
func (c *OpenTelemetryOperation) SetTagString(key, value string) {
	if c.span != nil {
		c.span.SetAttributes(attribute.Key(key).String(value))
	}
}

// SetTagBool sets a bool attribute
func (c *OpenTelemetryOperation) SetTagBool(key string, value bool) {
	if c.span != nil {
		c.span.SetAttributes(attribute.Key(key).Bool(value))
	}
}

// SetTagInt sets an int attribute
func (c *OpenTelemetryOperation) SetTagInt(key string, value int) {
	if c.span != nil {
		c.span.SetAttributes(attribute.Key(key).Int(value))
	}
}

// SetLog attaches a log-like event to span (and optionally sends to Datadog)
func (c *OpenTelemetryOperation) SetLog(key string, val interface{}) {
	if !c.option.IsValid(c.contentType) {
		return
	}

	if c.span != nil {
		value := val
		// try to decode stringified JSON into object to keep structure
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
				if meta, valEnc, err := c.option.EncryptionProvider.Encrypt(vs); err == nil {
					value = "encrypted::" + meta + "::" + traceHexEncode(valEnc)
				} else {
					if c.option.Logger != nil {
						c.option.Logger.Error("Error on encrypt span log: %s", err.Error())
					}
				}
			}
		}

		// attach as event for non-datadog providers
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

		// datadog: push to datadog trace queue/logs pipeline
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

// OutgoingContext returns the outgoing context (with injected traceparent)
func (c *OpenTelemetryOperation) OutgoingContext() context.Context {
	if c.context == nil {
		return context.Background()
	}
	return c.context
}

// IncomingContext returns incoming context
func (c *OpenTelemetryOperation) IncomingContext() context.Context {
	if c.context == nil {
		return context.Background()
	}
	return c.context
}

// SetLogType sets an explicit log type for this operation.
// Accepted values: "LOG", "APM", "ACCESS", "AUDIT" (case-insensitive).
func (c *OpenTelemetryOperation) SetLogType(t string) {
	if len(t) == 0 {
		return
	}
	c.logType = strings.ToUpper(t)
}

// GetLogType returns explicit log type if set, otherwise attempts to auto-detect.
func (c *OpenTelemetryOperation) GetLogType() string {
	if c.logType != "" {
		return c.logType
	}
	return c.autoDetectLogType()
}

func (c *OpenTelemetryOperation) autoDetectLogType() string {
	ln := strings.ToLower(c.name)
	typ := strings.ToLower(c.types)

	// SERVICE-TO-SERVICE untuk outgoing HTTP Client
	if strings.Contains(typ, "http.client") {
		return "SERVICE_TO_SERVICE"
	}

	// ACCESS_LOG untuk incoming request handler
	if strings.Contains(typ, "http.server") || c.request != nil {
		return "ACCESS_LOG"
	}

	// APM untuk DB/cache/redis dll
	if strings.Contains(ln, "db") || strings.Contains(ln, "sql") ||
		strings.Contains(ln, "redis") || strings.Contains(ln, "cache") {
		return "APM"
	}

	// AUDIT_TRAIL jika nama mengandung audit
	if strings.Contains(ln, "audit") {
		return "AUDIT_TRAIL"
	}

	// Default
	return "LOG"
}

// Fatal marks operation as fatal and emits a structured log
func (c *OpenTelemetryOperation) Fatal() {
	c.SetTagBool("panic", true)
	c.SetTagBool("fatal", true)
	c.fatalError = true

	// If logger available, also emit an AUDIT/LOG depending on auto-detect
	lt := c.GetLogType()
	if lt == "" {
		lt = "LOG"
	}
	if c.option.Logger != nil {
		caller := loggerInterfaces.GetCaller(3)
		meta := map[string]any{
			"log_type":  lt,
			"operation": c.name,
			"env":       c.env,
			"service":   c.serviceName,
			"caller":    fmt.Sprintf("%s:%d", caller.File, caller.Line),
			"fatal":     true,
		}
		if sc := c.span.SpanContext(); sc.IsValid() {
			meta["trace_id"] = sc.TraceID().String()
			meta["span_id"] = sc.SpanID().String()
		}
		// use Notice for AUDIT, Error for LOG by default
		if lt == "AUDIT" {
			c.option.Logger.Notice(map[string]any{"message": c.name, "metadata": meta})
		} else {
			c.option.Logger.Error(map[string]any{"message": "fatal error", "metadata": meta})
		}
	}
}

// Error handles an error: set span status, datadog, and emit structured log with proper log_type
func (c *OpenTelemetryOperation) Error(err error) {
	// If span is nil, we still try to log using logger
	if c.span == nil {
		if err == nil {
			return
		}
		caller := loggerInterfaces.GetCaller(3)
		if c.option.Logger != nil {
			meta := map[string]any{
				"log_type":  "LOG",
				"operation": c.name,
				"env":       c.env,
				"service":   c.serviceName,
				"caller":    fmt.Sprintf("%s:%d", caller.File, caller.Line),
				"error":     err.Error(),
			}
			c.option.Logger.Error(map[string]any{"message": err.Error(), "metadata": meta})
		}
		c.haveError = true
		return
	}

	if err == nil {
		return
	}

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

	// set span status (non-datadog)
	if c.option.Provider != interfaces.ProviderDatadog {
		jj, _ := json.Marshal(msg)
		c.span.SetStatus(codes.Error, string(jj))
	}

	// datadog behaviour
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

	// Determine log type: explicit -> autodetect -> default LOG
	lt := c.logType
	if lt == "" {
		lt = c.autoDetectLogType()
	}
	if lt == "" {
		lt = "LOG"
	}

	// Emit structured application log via configured logger
	if c.option.Logger != nil {
		meta := map[string]any{
			"log_type":  lt,
			"operation": c.name,
			"env":       c.env,
			"service":   c.serviceName,
			"caller":    fmt.Sprintf("%s:%d", caller.File, caller.Line),
			"error":     err.Error(),
		}
		if sc := c.span.SpanContext(); sc.IsValid() {
			meta["trace_id"] = sc.TraceID().String()
			meta["span_id"] = sc.SpanID().String()
			if dd := ConvertTraceIDToDatadogFormat(sc.TraceID().String()); dd != "" {
				meta["datadog_trace_id"] = dd
			}
		}

		switch lt {
		case "APM":
			// APM: use Info with metadata (APM consumers can route by log_type)
			c.option.Logger.Info(map[string]any{"message": c.name, "metadata": meta})
		case "ACCESS":
			// ACCESS: include http method/path if available
			c.option.Logger.Info(map[string]any{"message": fmt.Sprintf("%s %s -> error", meta["http.method"], meta["http.path"]), "metadata": meta})
		case "AUDIT":
			// AUDIT: use Notice to highlight importance
			c.option.Logger.Notice(map[string]any{"message": c.name, "metadata": meta})
		default:
			// default LOG => Error level
			c.option.Logger.Error(map[string]any{"message": err.Error(), "metadata": meta})
		}
	}

	c.haveError = true
}

// StatusOK sets span status OK
func (c *OpenTelemetryOperation) StatusOK(des string) {
	if c.span != nil {
		c.span.SetStatus(codes.Ok, des)
	}
}

// Finish ends span and cleans storage if needed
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
				if grpcUtil.IsGrpcRequest(c.request) {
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
			if c.option.Logger != nil {
				c.option.Logger.Trace("Finish operation %s:%s (%s)",
					c.span.SpanContext().TraceID().String(),
					c.span.SpanContext().SpanID().String(), c.name)
			}
		}
	}

	if c.isSaving {
		if c.span != nil {
			c.storage.Delete(c.span.SpanContext().TraceID().String())
			c.storage.Delete(c.span.SpanContext().SpanID().String())
		}
	}
}

// Save stores operation into storage for later InjectRootData etc.
func (c *OpenTelemetryOperation) Save(request *http.Request) {
	if !c.option.IsValid(c.contentType) {
		return
	}
	id := ""
	if c.span != nil {
		id = c.span.SpanContext().TraceID().String()
	}
	c.isSaving = true
	if request != nil {
		request.Header.Set("Trace-Id", id)
	}
	c.request = request
	if id != "" {
		c.storage.Store(id, c)
	}
}

// Helper: small helper to encode encrypted bytes if needed (replaceable)
func traceHexEncode(b []byte) string {
	return fmt.Sprintf("%x", b)
}
