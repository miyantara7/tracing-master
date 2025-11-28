package lib

import (
	"context"
	"fmt"
	"os"
	"strings"

	gUtils "github.com/miyantara7/utils-master/grpc"

	loggerInterfaces "github.com/miyantara7/logger-master/interfaces"

	"github.com/miyantara7/tracing-master/interfaces"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	ddotel "gopkg.in/DataDog/dd-trace-go.v1/ddtrace/opentelemetry"
	"gopkg.in/DataDog/dd-trace-go.v1/ddtrace/tracer"
)

type Datadog struct {
	option      interfaces.Option
	storage     *Storages
	tracer      trace.Tracer
	provider    *ddotel.TracerProvider
	ctx         context.Context
	pbr         propagation.TextMapPropagator
	env         string
	serviceName string
}

func NewDatadog(option interfaces.Option) *Datadog {
	return &Datadog{option: option, storage: NewStorages(),
		ctx: context.Background()}
}

func (c *Datadog) Setup() (err error) {
	c.serviceName = strings.ReplaceAll(strings.ToLower(c.option.Name), " ", "-")
	c.env = os.Getenv("ENVIRONMENT")
	if len(c.env) == 0 {
		c.env = "development"
	}
	c.provider = ddotel.NewTracerProvider(tracer.WithService(c.serviceName),
		tracer.WithEnv(c.env), tracer.WithLogger(c))
	c.pbr = propagation.NewCompositeTextMapPropagator(propagation.TraceContext{},
		propagation.Baggage{})
	otel.SetTracerProvider(c.provider)
	otel.SetTextMapPropagator(c.pbr)

	c.tracer = struct{ trace.Tracer }{otel.Tracer(c.serviceName)}

	if c.option.Logger != nil {
		if len(os.Getenv("DD_API_KEY")) != 0 && len(os.Getenv("DD_SITE")) != 0 {
			go c.option.Logger.RunDatadogTraceLogExporter()
		}

	}

	return nil
}

func (c *Datadog) Closing() (err error) {
	if c.provider != nil {
		err = c.provider.Shutdown()
	}
	return err
}

func (c *Datadog) InjectRootData(ctx context.Context, key string, data interface{},
	opts ...interfaces.InteractionOption) {
	meta := gUtils.ExtractIncoming(ctx)

	if v, ok := c.storage.Load(meta.Get("Trace-Id")); ok {
		if val, ok := v.(interfaces.Interaction); ok {
			if err := interfaces.GetInteractionError(opts); err != nil {
				val.Error(fmt.Errorf("%s", data))
			} else {
				val.SetLog(key, data)
			}
		}
	}

}

func (c *Datadog) SetDefaultLogs(span *OpenTelemetryOperation, skip int) {
	if span.span != nil {
		caller := loggerInterfaces.GetCaller(skip)
		span.span.AddEvent("Caller",
			trace.WithAttributes(attribute.Key("Payload").String(caller.String())))
	}

	if len(span.types) != 0 {
		if span.span != nil {
			span.span.SetAttributes(attribute.Key("kind").String(span.types))
		}
	}
}

func (c *Datadog) Operation(ctx context.Context, opts ...interfaces.InteractionOption) interfaces.Interaction {
	return NewOpenTelemetryOperation(c.env, c.serviceName, ctx, c.option, c.storage, c.pbr, c.tracer, opts...)
}

func (c *Datadog) GetFormattedTraceID(ctx context.Context) (id string) {
	newCtx := c.pbr.Extract(ctx, propagation.HeaderCarrier{})
	parentId, _ := GetID(newCtx)
	lns := strings.Split(parentId, "-")
	if len(lns) != 0 {
		traceId := lns[1]
		if trId, err := trace.TraceIDFromHex(traceId); err == nil {
			return ConvertTraceIDToDatadogFormat(trId.String())
		}
	}
	return id
}

// Log - implement datadog logger interface
func (c *Datadog) Log(msg string) {
	if c.option.Logger != nil {
		c.option.Logger.Trace(strings.TrimSuffix(msg, "\n"))
	}
}
