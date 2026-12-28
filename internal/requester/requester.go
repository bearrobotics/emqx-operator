package requester

import (
	"bytes"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"time"

	emperror "emperror.dev/errors"
)

// requestTimeout bounds every management API call. Without it a core that
// accepts the connection but never answers blocks the reconcile forever.
var requestTimeout = 15 * time.Second

// dialTimeout stays below requestTimeout so an unreachable node fails as a dial
// error, which is what lets a write move on to the next node.
var dialTimeout = 5 * time.Second

type HeaderOpt struct {
	Key   string
	Value string
}

type RequesterInterface interface {
	GetURL(path string, query ...string) url.URL
	GetHost() string
	GetUsername() string
	GetPassword() string
	Request(method string, url url.URL, body []byte, header http.Header) (resp *http.Response, respBody []byte, err error)
}

type Requester struct {
	Schema   string
	Host     string
	Username string
	Password string
}

func (requester *Requester) GetUsername() string {
	return requester.Username
}

func (requester *Requester) GetPassword() string {
	return requester.Password
}

func (requester *Requester) GetHost() string {
	return requester.Host
}

func (requester *Requester) GetSchema() string {
	if requester.Schema == "" {
		return "http"
	}
	return requester.Schema
}

func (requester *Requester) GetURL(path string, query ...string) url.URL {
	url := url.URL{
		Scheme: requester.GetSchema(),
		Host:   requester.GetHost(),
		Path:   path,
	}
	for _, q := range query {
		if url.RawQuery == "" {
			url.RawQuery = q
			continue
		}
		url.RawQuery += "&" + q
	}
	return url
}

func (requester *Requester) Request(method string, url url.URL, body []byte, header http.Header) (resp *http.Response, respBody []byte, err error) {
	if url.Scheme == "" {
		url.Scheme = requester.GetSchema()
	}
	if url.Host == "" {
		url.Host = requester.GetHost()
	}

	req, err := http.NewRequest(method, url.String(), bytes.NewReader(body))
	if err != nil {
		return nil, nil, emperror.Wrap(err, "failed to create request")
	}

	for k, v := range header {
		req.Header[k] = v
	}
	if req.Header.Get("Authorization") == "" {
		req.SetBasicAuth(requester.GetUsername(), requester.GetPassword())
	}
	if req.Header.Get("Content-Type") == "" {
		req.Header.Set("Content-Type", "application/json")
	}
	if req.Header.Get("Accept") == "" {
		req.Header.Set("Accept", "application/json")
	}
	req.Close = true

	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.TLSClientConfig.InsecureSkipVerify = true
	tr.DialContext = (&net.Dialer{Timeout: dialTimeout, KeepAlive: 30 * time.Second}).DialContext
	httpClient := http.Client{Transport: tr, Timeout: requestTimeout}
	resp, err = httpClient.Do(req)
	if err != nil {
		return nil, nil, emperror.Wrap(err, "failed to request API")
	}

	defer resp.Body.Close()
	body, err = io.ReadAll(resp.Body)
	if err != nil {
		return resp, nil, emperror.Wrap(err, "failed to read response body")
	}
	return resp, body, nil
}

// FailoverRequester tries each requester in order. A read moves on when a node
// does not answer or answers 5xx. A write moves on only when the connection was
// never made, so a write a node may have received is never sent twice.
type FailoverRequester struct {
	Requesters []RequesterInterface
}

func (f *FailoverRequester) GetURL(path string, query ...string) url.URL {
	return f.Requesters[0].GetURL(path, query...)
}
func (f *FailoverRequester) GetHost() string     { return f.Requesters[0].GetHost() }
func (f *FailoverRequester) GetUsername() string { return f.Requesters[0].GetUsername() }
func (f *FailoverRequester) GetPassword() string { return f.Requesters[0].GetPassword() }

func (f *FailoverRequester) Request(method string, url url.URL, body []byte, header http.Header) (resp *http.Response, respBody []byte, err error) {
	for _, r := range f.Requesters {
		target := url
		target.Scheme = ""
		target.Host = r.GetHost()
		resp, respBody, err = r.Request(method, target, body, header)
		if method == http.MethodGet {
			if err == nil && resp.StatusCode < http.StatusInternalServerError {
				return resp, respBody, nil
			}
		} else if !isDialError(err) {
			return resp, respBody, err
		}
	}
	return resp, respBody, err
}

func isDialError(err error) bool {
	var opErr *net.OpError
	return errors.As(err, &opErr) && opErr.Op == "dial"
}

// Mock
type FakeRequester struct {
	ReqFunc func(method string, url url.URL, body []byte, header http.Header) (resp *http.Response, respBody []byte, err error)
}

func (f *FakeRequester) GetURL(path string, query ...string) url.URL { return url.URL{Path: path} }
func (f *FakeRequester) GetSchema() string                           { return "http" }
func (f *FakeRequester) GetHost() string                             { return "" }
func (f *FakeRequester) GetUsername() string                         { return "" }
func (f *FakeRequester) GetPassword() string                         { return "" }
func (f *FakeRequester) Request(method string, url url.URL, body []byte, header http.Header) (resp *http.Response, respBody []byte, err error) {
	return f.ReqFunc(method, url, body, header)
}
