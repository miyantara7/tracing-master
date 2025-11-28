package interceptor

import (
	"bytes"
	"io"
	"io/ioutil"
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
	// ensure body closure at end of this invocation only for local copies
	defer func() {
		// do not close original r.Body here; it will be closed by the transport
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
		if trs != nil {
			trs.SetTagString("http.method", r.Method)
			parentCtx = trs.OutgoingContext()
			newHeaders := grpcUtil.ExtractOutgoing(parentCtx).ToHttpHeader()
			newParent := newHeaders.Get("Traceparent")
			if len(newParent) != 0 {
				r.Header.Set("Traceparent", newParent)
			}
			defer trs.Finish()
		}
	}

	// --- REQUEST BODY LOGGING (limited) ---
	if c.logSaveConfig.RequestBody {
		if strings.Contains(r.Header.Get("Content-Type"), "application/json") {
			if r.Body != nil && c.tr != nil && trs != nil {
				switch r.Method {
				case http.MethodPost, http.MethodPut, http.MethodPatch:
					// read limited
					maxSize := int64(c.logSaveConfig.MaxBodyLogSize)
					if maxSize == 0 {
						maxSize = 1 << 20 // default 1MB
					}
					b, truncated, newBody, err := ReadLimited(r.Body, maxSize)
					if err == nil {
						// restore body for actual transport
						r.Body = newBody
						// build data with trace id
						traceID := c.tr.GetFormattedTraceID(trs.OutgoingContext())
						payload := map[string]any{
							"trace_id":  traceID,
							"data":      string(b),
							"truncated": truncated,
						}
						trs.SetLog("Request Data", payload)
					} else {
						// if read fails, set body back (try best-effort)
						// we will not log body if error
						// recreate empty body so transport not see EOF
						r.Body = io.NopCloser(bytes.NewReader(nil))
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
			// include trace id in header log as well
			traceID := c.tr.GetFormattedTraceID(trs.OutgoingContext())
			headerPayload := map[string]any{
				"trace_id":   traceID,
				"headers":    meta.ToJSONString(), // hypothetical; if ToJSONString only, keep as string
				"header_str": meta.ToJSONString(),
			}
			trs.SetLog("Request Header", headerPayload)
		}
	}

	// Execute request
	res, err := c.core.RoundTrip(newReq)
	if err != nil && trs != nil {
		trs.Error(err)
	}

	// --- RESPONSE BODY LOGGING (limited) ---
	if c.logSaveConfig.ResponseBody && res != nil {
		if res.Header != nil && strings.Contains(res.Header.Get("Content-Type"), "application/json") {
			if res.Body != nil && c.tr != nil && trs != nil {
				maxSize := int64(c.logSaveConfig.MaxBodyLogSize)
				if maxSize == 0 {
					maxSize = 1 << 20
				}

				b, truncated, _, err := ReadLimited(res.Body, maxSize)
				if err == nil {
					// restore response body for caller
					res.Body = io.NopCloser(bytes.NewReader(b))
					// build data with trace id
					traceID := c.tr.GetFormattedTraceID(trs.OutgoingContext())
					payload := map[string]any{
						"trace_id":  traceID,
						"data":      string(b),
						"truncated": truncated,
					}
					trs.SetLog("Response Data", payload)
				} else {
					// if read fails, try to leave original body; but safer to set empty body
					res.Body = io.NopCloser(bytes.NewReader(nil))
				}
			}
		}
	}

	// save response header (with trace id)
	if c.logSaveConfig.ResponseHeader && res != nil && res.Header != nil {
		if c.tr != nil && trs != nil {
			traceID := c.tr.GetFormattedTraceID(trs.OutgoingContext())
			metaResponse := grpcUtil.ExtractIncoming(grpcUtil.NewContextFromRequest(&http.Request{
				Header: res.Header,
			})).ToJSONString()
			trs.SetLog("Response Header", map[string]any{
				"trace_id":   traceID,
				"header_str": metaResponse,
			})
		}
	}

	// add tags
	if c.tr != nil && trs != nil && res != nil {
		if err != nil {
			trs.SetTagInt("http.status_code", http.StatusInternalServerError)
		} else {
			trs.SetTagInt("http.status_code", res.StatusCode)
		}
	}

	return res, err
}

// ReadLimited reads up to maxBytes from r and returns bytes and truncated flag.
// It returns the new io.ReadCloser to set back on request/response body.
func ReadLimited(rc io.ReadCloser, maxBytes int64) (data []byte, truncated bool, newBody io.ReadCloser, err error) {
	if rc == nil {
		return nil, false, nil, nil
	}
	limitReader := io.LimitReader(rc, maxBytes+1)
	b, err := ioutil.ReadAll(limitReader)
	_ = rc.Close()
	if err != nil {
		return nil, false, nil, err
	}
	if int64(len(b)) > maxBytes {
		// truncated (we read maxBytes+1, so drop last)
		truncated = true
		b = b[:maxBytes]
	}
	return b, truncated, io.NopCloser(bytes.NewReader(b)), nil
}
