package lib

import (
	"context"
	"encoding/json"
	"net/http"
	"reflect"
	"strconv"
	"strings"

	gUtils "github.com/miyantara7/utils-master/grpc"

	"github.com/miyantara7/tracing-master/interfaces"
)

type Modules struct {
	Option   interfaces.Option
	provider interfaces.TracingProvider
}

func NewLib() interfaces.Tracing {
	return &Modules{}
}

func (c *Modules) New() interfaces.Tracing {
	return NewLib()
}

func (c *Modules) Init(option interfaces.Option) {

	if len(option.AllowLogging) == 0 {
		option.AllowLogging = interfaces.DefaultAllowLogging
	}

	if option.EncryptSpanLog && option.EncryptionProvider == nil {
		option.EncryptSpanLog = false
		if option.Logger != nil {
			option.Logger.Warning("EncryptionProvider is not set, disable EncryptSpanLog")
		}
	}

	option.IsValid = func(s string) (valid bool) {
		sv := strings.ToLower(s)
		for _, sp := range option.AllowLogging {
			if sp == "*" {
				valid = true
				break
			} else if strings.Contains(sv, strings.ToLower(sp)) {
				valid = true
				break
			}
		}
		return valid
	}

	c.Option = option

	if c.Option.Provider == interfaces.ProviderJaeger {
		c.provider = NewJaeger(c.Option)
		_ = c.provider.Setup()
	}

	if c.Option.Provider == interfaces.ProviderDatadog {
		c.provider = NewDatadog(c.Option)
		_ = c.provider.Setup()
	}

}

func (c *Modules) GetConfig() interfaces.Option {
	return c.Option
}

func (c *Modules) Closing() (err error) {
	if c.Option.Logger != nil {
		c.Option.Logger.Info("Closing tracer")
	}
	if c.provider != nil {
		err = c.provider.Closing()
	}

	if c.Option.Logger != nil {
		c.Option.Logger.Info("Trace closed")
	}

	return err
}

func (c *Modules) InjectRootData(ctx context.Context, key string, data interface{},
	opts ...interfaces.InteractionOption) {

	if data != nil {
		vv := reflect.TypeOf(data)
		switch vv.Kind() {
		case reflect.String:
		default:
			da, _ := json.Marshal(data)
			data = string(da)
		}
	}

	if c.provider != nil {
		c.provider.InjectRootData(ctx, key, data, opts...)
	}

}

func (c *Modules) GetFormattedTraceID(ctx context.Context) (id string) {
	if c.provider != nil {
		return c.provider.GetFormattedTraceID(ctx)
	}
	return id
}

// Operation - default operation is empty
type Operation struct {
	operation interface{}
	context   context.Context
}

func (c *Operation) Finish() {
	if c.operation != nil {
		if val, ok := c.operation.(interfaces.Interaction); ok {
			val.Finish()
		}
	}
}

func (c *Operation) Error(err error) {

	if c.operation != nil {
		if val, ok := c.operation.(interfaces.Interaction); ok {
			val.Error(err)
		}
	}

}

func (c *Operation) Fatal() {
	if c.operation != nil {
		if val, ok := c.operation.(interfaces.Interaction); ok {
			val.Fatal()
		}
	}
}

func (c *Operation) StatusOK(data string) {
	if c.operation != nil {
		if val, ok := c.operation.(interfaces.Interaction); ok {
			val.StatusOK(data)
		}
	}
}

func (c *Operation) SetTagString(key, value string) {
	if c.operation != nil {
		if val, ok := c.operation.(interfaces.Interaction); ok {
			val.SetTagString(key, value)
		}
	}
}

func (c *Operation) SetTagBool(key string, value bool) {
	if c.operation != nil {
		if val, ok := c.operation.(interfaces.Interaction); ok {
			val.SetTagBool(key, value)
		}
	}
}

func (c *Operation) SetTagInt(key string, value int) {
	if c.operation != nil {
		if val, ok := c.operation.(interfaces.Interaction); ok {
			val.SetTagInt(key, value)
		}
	}
}

func (c *Operation) SetLog(name string, data interface{}) {
	vv := reflect.TypeOf(data)
	switch vv.Kind() {
	case reflect.String:
	default:
		da, _ := json.Marshal(data)
		data = string(da)
	}

	if c.operation != nil {
		if val, ok := c.operation.(interfaces.Interaction); ok {
			val.SetLog(name, data)
		}
	}

}

func (c *Operation) OutgoingContext() context.Context {
	mdd := gUtils.ExtractIncoming(c.context)
	return mdd.ToOutgoing(c.context)
}

func (c *Operation) IncomingContext() context.Context {
	return c.context
}

func (c *Modules) Operation(ctx context.Context, opts ...interfaces.InteractionOption) interfaces.Interaction {

	opp := &Operation{context: ctx}

	if c.provider != nil {
		opp.operation = c.provider.Operation(opp.context, opts...)
		if val, ok := opp.operation.(interfaces.Interaction); ok {
			opp.context = gUtils.ExtractIncoming(val.OutgoingContext()).ToIncoming(val.OutgoingContext())
		}
	}

	return opp
}

func (c *Modules) GrpcOperation(ctx context.Context, m map[string]string, opts ...interfaces.InteractionOption) interfaces.Interaction {
	md := gUtils.ExtractIncoming(ctx)
	md.Set("content-type", "application/grpc")
	for k, s := range m {
		md.Set(k, s)
	}
	return c.Operation(md.ToIncoming(ctx), opts...)
}

func GetContentType(ctx context.Context, request *http.Request) (contentType string) {
	meta := gUtils.ExtractIncoming(ctx)
	contentType = meta.Get("content-type")
	if len(contentType) != 0 {
		return contentType
	}

	if len(contentType) == 0 {
		meta := gUtils.ExtractOutgoing(ctx)
		contentType = meta.Get("content-type")
	}

	if len(contentType) != 0 {
		return contentType
	}

	if request != nil {
		meta := gUtils.ExtractIncoming(gUtils.NewContextFromRequest(request))
		contentType = meta.Get("content-type")
	}

	return contentType
}

func GetID(ctx context.Context) (id string, haveParent bool) {
	mm := gUtils.ExtractIncoming(ctx)
	sst := mm.Get("Traceparent")
	if len(sst) != 0 {
		return sst, true
	}
	return id, false
}

func ConvertTraceIDToDatadogFormat(id string) string {
	if len(id) < 16 {
		return ""
	}
	if len(id) > 16 {
		id = id[16:]
	}
	intValue, err := strconv.ParseUint(id, 16, 64)
	if err != nil {
		return ""
	}
	return strconv.FormatUint(intValue, 10)
}
