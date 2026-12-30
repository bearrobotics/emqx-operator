package requester

import (
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRequestTimesOutOnServerThatNeverAnswers(t *testing.T) {
	saved := requestTimeout
	requestTimeout = 100 * time.Millisecond
	t.Cleanup(func() { requestTimeout = saved })

	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { <-release }))
	t.Cleanup(server.Close)
	t.Cleanup(func() { close(release) })

	r := &Requester{Host: strings.TrimPrefix(server.URL, "http://")}
	done := make(chan error, 1)
	go func() {
		_, _, err := r.Request(http.MethodGet, r.GetURL("api/v5/nodes"), nil, nil)
		done <- err
	}()

	select {
	case err := <-done:
		assert.Error(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("request did not time out")
	}
}

type stubRequester struct {
	host   string
	err    error
	status int
	calls  *[]string
}

func (s *stubRequester) GetURL(path string, query ...string) url.URL {
	return url.URL{Scheme: "http", Host: s.host, Path: path}
}
func (s *stubRequester) GetHost() string     { return s.host }
func (s *stubRequester) GetUsername() string { return "" }
func (s *stubRequester) GetPassword() string { return "" }
func (s *stubRequester) Request(method string, u url.URL, body []byte, header http.Header) (*http.Response, []byte, error) {
	*s.calls = append(*s.calls, method+" "+u.Host)
	if s.err != nil {
		return nil, nil, s.err
	}
	status := s.status
	if status == 0 {
		status = http.StatusOK
	}
	return &http.Response{StatusCode: status}, []byte("[]"), nil
}

func TestFailoverRequester(t *testing.T) {
	var calls []string
	f := &FailoverRequester{Requesters: []RequesterInterface{
		&stubRequester{host: "core-0:18083", err: errors.New("i/o timeout"), calls: &calls},
		&stubRequester{host: "core-1:18083", calls: &calls},
	}}

	t.Run("read moves to the next core", func(t *testing.T) {
		calls = nil
		resp, body, err := f.Request(http.MethodGet, f.GetURL("api/v5/nodes"), nil, nil)
		require.NoError(t, err)
		assert.Equal(t, http.StatusOK, resp.StatusCode)
		assert.Equal(t, "[]", string(body))
		assert.Equal(t, []string{"GET core-0:18083", "GET core-1:18083"}, calls)
	})

	t.Run("write stays on the first core", func(t *testing.T) {
		calls = nil
		_, _, err := f.Request(http.MethodPut, f.GetURL("api/v5/configs"), nil, nil)
		assert.Error(t, err)
		assert.Equal(t, []string{"PUT core-0:18083"}, calls)
	})
}

func TestFailoverRequesterMovesOnFrom5xx(t *testing.T) {
	var calls []string
	f := &FailoverRequester{Requesters: []RequesterInterface{
		&stubRequester{host: "core-0:18083", status: http.StatusServiceUnavailable, calls: &calls},
		&stubRequester{host: "core-1:18083", calls: &calls},
	}}
	resp, _, err := f.Request(http.MethodGet, f.GetURL("api/v5/nodes"), nil, nil)
	require.NoError(t, err)
	assert.Equal(t, http.StatusOK, resp.StatusCode)
	assert.Equal(t, []string{"GET core-0:18083", "GET core-1:18083"}, calls)

	calls = nil
	f.Requesters[0] = &stubRequester{host: "core-0:18083", status: http.StatusNotFound, calls: &calls}
	resp, _, err = f.Request(http.MethodGet, f.GetURL("api/v5/nodes/x"), nil, nil)
	require.NoError(t, err)
	assert.Equal(t, http.StatusNotFound, resp.StatusCode, "4xx is an answer, not a failover")
	assert.Equal(t, []string{"GET core-0:18083"}, calls)
}

func TestFailoverRequesterWriteMovesOnOnlyWhenNeverConnected(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	closed := listener.Addr().String()
	require.NoError(t, listener.Close())

	var got []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = append(got, r.Method)
	}))
	t.Cleanup(server.Close)
	live := strings.TrimPrefix(server.URL, "http://")

	f := &FailoverRequester{Requesters: []RequesterInterface{
		&Requester{Host: closed},
		&Requester{Host: live},
	}}
	resp, _, err := f.Request(http.MethodPut, f.GetURL("api/v5/configs"), nil, nil)
	require.NoError(t, err)
	assert.Equal(t, http.StatusOK, resp.StatusCode)
	server.Close()
	assert.Equal(t, []string{http.MethodPut}, got)

	var calls []string
	f = &FailoverRequester{Requesters: []RequesterInterface{
		&stubRequester{host: "core-0:18083", err: errors.New("i/o timeout"), calls: &calls},
		&stubRequester{host: "core-1:18083", calls: &calls},
	}}
	_, _, err = f.Request(http.MethodPut, f.GetURL("api/v5/configs"), nil, nil)
	assert.Error(t, err)
	assert.Equal(t, []string{"PUT core-0:18083"}, calls, "a write that may have landed is not repeated")
}

func TestFailoverRequesterWriteMovesOnFromDialTimeout(t *testing.T) {
	savedReq, savedDial := requestTimeout, dialTimeout
	requestTimeout, dialTimeout = 2*time.Second, 200*time.Millisecond
	t.Cleanup(func() { requestTimeout, dialTimeout = savedReq, savedDial })

	var got []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = append(got, r.Method)
	}))
	t.Cleanup(server.Close)

	f := &FailoverRequester{Requesters: []RequesterInterface{
		// TEST-NET-1 (RFC 5737) is never routed, so the connect hangs like a dead node's pod IP.
		&Requester{Host: "192.0.2.1:18083"},
		&Requester{Host: strings.TrimPrefix(server.URL, "http://")},
	}}
	resp, _, err := f.Request(http.MethodPut, f.GetURL("api/v5/configs"), nil, nil)
	require.NoError(t, err)
	assert.Equal(t, http.StatusOK, resp.StatusCode)
	server.Close()
	assert.Equal(t, []string{http.MethodPut}, got)
}
