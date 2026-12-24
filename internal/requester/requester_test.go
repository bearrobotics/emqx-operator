package requester

import (
	"errors"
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
	host  string
	err   error
	calls *[]string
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
	return &http.Response{StatusCode: http.StatusOK}, []byte("[]"), nil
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
