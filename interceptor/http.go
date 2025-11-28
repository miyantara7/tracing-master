package interceptor

import (
	"bytes"
	"io"
	"net/http"
	"strings"

	grpcUtil "github.com/miyantara7/utils-master/grpc"

	"github.com/miyantara7/tracing-master/interfaces"

	"google.golang.org/grpc/metadata"
)

type HttpRequestInterceptor struct {
	core          http.RoundTripper
	tr            interfaces.Tracing
	logSaveConfig interfaces.DefaultLogSpanSave
}

func NewHttpRequestInterceptor(tr interfaces.Tracing, core http.RoundTripper, logSaveConfig interfaces.DefaultLogSpanSave) HttpRequestInterceptor {
	return HttpRequestInterceptor{core: core, tr: tr, logSaveConfig: logSaveConfig}
}

// RoundTrip -
// Inject log request and response data only accept json format
// Another format will be ignored
// Only POST, PUT, PATCH method will be logged for request
func (c HttpRequestInterceptor) RoundTrip(r *http.Request) (*http.Response, error) {
	defer func() {
		if r.Body != nil {
			_ = r.Body.Close()
		}
	}()

	parentCtx := r.Context()

	var trs interfaces.Interaction
	if c.tr != nil {
		headers := grpcUtil.ExtractOutgoing(parentCtx).ToHttpHeader()
		parent := headers.Get("Traceparent")
		if len(parent) == 0 {
			parentCtx = metadata.NewOutgoingContext(parentCtx, nil)
		}

		if len(parent) != 0 {
			r.Header.Set("Traceparent", parent)
		}

		var operationName = ""
		if len(r.Header.Get("X-Operation-Name")) != 0 {
			operationName = " " + r.Header.Get("X-Operation-Name")
		}

		trs = c.tr.Operation(grpcUtil.NewContextFromRequest(r),
			interfaces.NewInteractionName("HTTP Client "+operationName),
			interfaces.NewInteractionTypeType("http.client"),
			interfaces.NewInteractionKind(interfaces.SpanKindClient),
		)
		trs.SetTagString("http.method", r.Method)
		parentCtx = trs.OutgoingContext()
		newHeaders := grpcUtil.ExtractOutgoing(parentCtx).ToHttpHeader()
		newParent := newHeaders.Get("Traceparent")
		if len(parent) != 0 {
			r.Header.Set("Traceparent", newParent)
		}

		defer trs.Finish()

	}

	// log body request
	if c.logSaveConfig.RequestBody {
		if strings.Contains(r.Header.Get("Content-Type"), "application/json") {
			if r.Body != nil && c.tr != nil && trs != nil {
				switch r.Method {
				case http.MethodPost, http.MethodPut, http.MethodPatch:
					if v, err := io.ReadAll(r.Body); err == nil {
						r.Body = io.NopCloser(bytes.NewBuffer(v))
						trs.SetLog("Request Data", string(v))
					}
				}
			}
		}
	}

	newReq := r.WithContext(parentCtx)
	// save request header
	if c.logSaveConfig.RequestHeader {
		if c.tr != nil && trs != nil {
			meta := grpcUtil.ExtractIncoming(grpcUtil.NewContextFromRequest(newReq))
			trs.SetLog("Request Header", meta.ToJSONString())
		}
	}

	res, err := c.core.RoundTrip(newReq)

	if err != nil && trs != nil {
		trs.Error(err)
	}

	// log body response
	if c.logSaveConfig.ResponseBody && res != nil {
		if res.Header != nil {
			if strings.Contains(res.Header.Get("Content-Type"), "application/json") {
				if res.Body != nil && c.tr != nil && trs != nil {
					if v, err := io.ReadAll(res.Body); err == nil {
						res.Body = io.NopCloser(bytes.NewBuffer(v))
						trs.SetLog("Response Data", string(v))
					}
				}
			}
		}
	}

	// save request header
	if c.logSaveConfig.ResponseHeader && res != nil {
		if res.Header != nil {
			if c.tr != nil && trs != nil {
				metaResponse := grpcUtil.ExtractIncoming(grpcUtil.NewContextFromRequest(&http.Request{
					Header: res.Header,
				})).ToJSONString()
				trs.SetLog("Response Header", metaResponse)
			}
		}
	}

	// add tags
	if c.tr != nil && trs != nil && res != nil {
		if err != nil {
			trs.SetTagInt("http.status_code", http.StatusInternalServerError)
		}

		if err == nil {
			trs.SetTagInt("http.status_code", res.StatusCode)
		}
	}

	return res, err
}
