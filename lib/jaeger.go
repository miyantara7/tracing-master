package lib

import (
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"

	loggerInterfaces "github.com/miyantara7/logger-master/interfaces"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/jaeger"

	gUtils "github.com/miyantara7/utils-master/grpc"

	"github.com/miyantara7/tracing-master/interfaces"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	traceSdk "go.opentelemetry.io/otel/sdk/trace"
	semConv "go.opentelemetry.io/otel/semconv/v1.7.0"
	"go.opentelemetry.io/otel/trace"
)

type Jaeger struct {
	option      interfaces.Option
	storage     *Storages
	tracer      trace.Tracer
	provider    *traceSdk.TracerProvider
	ctx         context.Context
	pbr         propagation.TextMapPropagator
	serviceName string
	env         string
}

func NewJaeger(option interfaces.Option) *Jaeger {
	return &Jaeger{option: option, storage: NewStorages(),
		ctx: context.Background()}
}

func (c *Jaeger) Setup() (err error) {
	var endPoint jaeger.EndpointOption
	host, port, err := net.SplitHostPort(c.option.Config.Jaeger.Url)
	if err != nil {
		c.option.Config.Jaeger.Url = "127.0.0.1:6831"
		host = "127.0.0.1"
		port = "6831"
	}

	sampleRate := os.Getenv("JAEGER_SAMPLE_PARAM")
	if len(sampleRate) == 0 {
		sampleRate = "1"
	}
	_ = os.Setenv("JAEGER_SAMPLE_PARAM", sampleRate)
	endPoint = jaeger.WithAgentEndpoint(
		jaeger.WithAgentHost(host),
		jaeger.WithAgentPort(port),
		jaeger.WithMaxPacketSize(65000),
		jaeger.WithLogger(c.option.Logger.New().NewSystemLogger()),
	)

	if len(c.option.Config.Jaeger.Endpoint) != 0 {
		client := &http.Client{
			Transport: NewHttpRequestInterceptor(c.option.Logger, &http.Transport{
				TLSClientConfig:   &tls.Config{InsecureSkipVerify: true},
				ForceAttemptHTTP2: true,
			}),
		}
		endPoint = jaeger.WithCollectorEndpoint(
			jaeger.WithEndpoint(c.option.Config.Jaeger.Endpoint),
			jaeger.WithHTTPClient(client),
		)
	}

	exp, err := jaeger.New(endPoint)

	if err != nil {
		return err
	}

	c.serviceName = strings.ReplaceAll(strings.ToLower(c.option.Name), " ", "-")
	c.env = os.Getenv("ENVIRONMENT")
	if len(c.env) == 0 {
		c.env = "development"
	}

	res, err := resource.New(context.Background(),
		resource.WithFromEnv(),
		resource.WithProcess(),
		resource.WithTelemetrySDK(),
		resource.WithHost(),
		resource.WithAttributes(semConv.ServiceNameKey.String(c.serviceName),
			attribute.String("environment", c.env),
		),
	)

	if err != nil {
		return err
	}

	c.provider = traceSdk.NewTracerProvider(
		traceSdk.WithSampler(traceSdk.AlwaysSample()),
		traceSdk.WithBatcher(exp),
		traceSdk.WithResource(res),
	)

	otel.SetTracerProvider(c.provider)
	c.pbr = propagation.NewCompositeTextMapPropagator(propagation.TraceContext{}, propagation.Baggage{})
	otel.SetTextMapPropagator(c.pbr)

	tracerName := c.serviceName
	if tracerName == "" {
		if proc := os.Args[0]; proc != "" {
			tracerName = filepath.Base(proc)
		} else {
			tracerName = "unknown-service"
		}
	}
	c.tracer = otel.Tracer(tracerName)

	return err
}

func (c *Jaeger) InjectRootData(ctx context.Context, key string, data interface{},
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

func (c *Jaeger) Closing() (err error) {
	if c.provider != nil {
		err = c.provider.Shutdown(c.ctx)
	}
	return err
}

func (c *Jaeger) Operation(ctx context.Context, opts ...interfaces.InteractionOption) interfaces.Interaction {
	return NewOpenTelemetryOperation(c.env, c.serviceName, ctx, c.option, c.storage, c.pbr, c.tracer, opts...)
}

func (c *Jaeger) GetFormattedTraceID(ctx context.Context) (id string) {
	newCtx := c.pbr.Extract(ctx, propagation.HeaderCarrier{})
	parentId, _ := GetID(newCtx)
	lns := strings.Split(parentId, "-")
	if len(lns) > 1 {
		traceId := lns[1]
		if trId, err := trace.TraceIDFromHex(traceId); err == nil {
			return trId.String()
		}
	}
	return id
}

// HttpRequestInterceptor for logging jaeger request
type HttpRequestInterceptor struct {
	core http.RoundTripper
	log  loggerInterfaces.Logger
}

func (c HttpRequestInterceptor) RoundTrip(r *http.Request) (*http.Response, error) {
	res, err := c.core.RoundTrip(r)
	if c.log != nil && err != nil {
		c.log.Error("[tracing][jaeger] %s %s %s%s: %s", r.Proto, r.Method, r.URL.Host, r.URL.Path, err.Error())
	}
	return res, err
}
func NewHttpRequestInterceptor(log loggerInterfaces.Logger, core http.RoundTripper) HttpRequestInterceptor {
	return HttpRequestInterceptor{core: core, log: log}
}
