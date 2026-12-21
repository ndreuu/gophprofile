package httpapi

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"gophprofile/internal/adapters/memory"
	"gophprofile/internal/adapters/s3"
	"gophprofile/internal/domain"
	"gophprofile/internal/service"
)

func TestMutationHeadersAreValidatedBeforeService(t *testing.T) {
	for _, endpoint := range []struct{ method, path string }{
		{http.MethodPost, "/api/v1/avatars"},
		{http.MethodPost, "/web/upload"},
		{http.MethodDelete, "/api/v1/avatars/a"},
		{http.MethodDelete, "/api/v1/users/owner/avatar"},
	} {
		t.Run(endpoint.method+endpoint.path, func(t *testing.T) {
			for _, userID := range []string{" owner ", "\towner", "owner\n", strings.Repeat("u", 256)} {
				w := request(testHandler(&fakeService{}), endpoint.method, endpoint.path, userID, nil)
				requireStatus(t, w, http.StatusBadRequest)
			}
			r := httptest.NewRequest(endpoint.method, endpoint.path, nil)
			r.Header.Add("X-User-ID", "owner")
			r.Header.Add("X-User-ID", "another-owner")
			w := httptest.NewRecorder()
			testHandler(&fakeService{}).ServeHTTP(w, r)
			requireStatus(t, w, http.StatusBadRequest)
		})
	}
}

type failedReader struct{}

func (failedReader) Read([]byte) (int, error) { return 0, errors.New("secret storage URL unavailable") }

func TestContentReadFailureIsJSONAndNotAnEmptySuccessfulImage(t *testing.T) {
	for _, body := range []io.Reader{failedReader{}, strings.NewReader("")} {
		reader := &trackingReader{Reader: body}
		f := &fakeService{content: func(context.Context, string, string) (domain.Avatar, io.ReadCloser, string, error) {
			return domain.Avatar{ID: "a", Size: 8, UpdatedAt: time.Unix(1, 0)}, reader, "image/png", nil
		}}
		w := request(testHandler(f), http.MethodGet, "/api/v1/avatars/a", "", nil)
		requireStatus(t, w, http.StatusInternalServerError)
		if !strings.HasPrefix(w.Header().Get("Content-Type"), "application/json") {
			t.Fatal("storage read failure must be JSON")
		}
		if strings.Contains(w.Body.String(), "secret") {
			t.Fatal("storage error details leaked")
		}
		if w.Header().Get("ETag") != "" || w.Header().Get("Content-Length") != "" || w.Header().Get("Cache-Control") != "no-store" {
			t.Fatalf("error has successful image headers: %v", w.Header())
		}
		if !reader.closed {
			t.Fatal("failed object reader not closed")
		}
	}
}

func TestS3StreamFailuresOpenCircuitBeforeSixthRequest(t *testing.T) {
	firstBlock := strings.Repeat("a", 32<<10)
	var requests, reads atomic.Int32
	storage := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Has("location") {
			_, _ = io.WriteString(w, "<LocationConstraint>us-east-1</LocationConstraint>")
			return
		}
		requests.Add(1)
		w.Header().Set("Content-Length", strconv.Itoa(2*len(firstBlock)))
		w.Header().Set("Last-Modified", "Mon, 02 Jan 2006 15:04:05 GMT")
		w.Header().Set("ETag", `"avatar"`)
		if r.Method == http.MethodHead {
			return
		}
		reads.Add(1)
		_, _ = io.WriteString(w, firstBlock)
		w.(http.Flusher).Flush()
		conn, _, err := w.(http.Hijacker).Hijack()
		if err != nil {
			t.Error(err)
			return
		}
		_ = conn.Close()
	}))
	t.Cleanup(storage.Close)
	ctx := t.Context()
	store, err := s3.New(ctx, strings.TrimPrefix(storage.URL, "http://"), "access", "secret", "avatars", false)
	if err != nil {
		t.Fatal(err)
	}
	repo := memory.NewRepository()
	avatar := domain.Avatar{ID: "c683c42b-2fb2-4166-bcd8-aa3fd8bcaa1e", Thumbnails: []domain.Thumbnail{{Size: "100x100", S3Key: "image.jpg"}}}
	if err := repo.Create(ctx, avatar, domain.Event{}); err != nil {
		t.Fatal(err)
	}
	api := httptest.NewServer(New(service.New(repo, store, nil), nil, nil))
	t.Cleanup(api.Close)
	client := api.Client()
	client.Timeout = 5 * time.Second
	url := api.URL + "/api/v1/avatars/" + avatar.ID + "?size=100x100"
	for i := 1; i <= 5; i++ {
		response, err := client.Get(url)
		if err != nil {
			t.Fatalf("request %d: %v", i, err)
		}
		body, err := io.ReadAll(response.Body)
		_ = response.Body.Close()
		if response.StatusCode != http.StatusOK || string(body) != firstBlock || !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Errorf("request %d: status=%d bytes=%d read error=%v", i, response.StatusCode, len(body), err)
		}
	}
	before := requests.Load()
	response, err := client.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, response.Body)
	_ = response.Body.Close()
	if response.StatusCode != http.StatusServiceUnavailable || response.Header.Get("Retry-After") != "10" {
		t.Errorf("sixth request: status=%d, Retry-After=%q", response.StatusCode, response.Header.Get("Retry-After"))
	}
	if reads.Load() != 5 || requests.Load() != before {
		t.Errorf("sixth request reached S3: reads=%d requests=%d before=%d", reads.Load(), requests.Load(), before)
	}
}

func TestUploadAllowsExactlyTenMiBWithMultipartOverhead(t *testing.T) {
	f := &fakeService{upload: func(_ context.Context, _, _ string, body []byte) (domain.Avatar, error) {
		if int64(len(body)) != domain.MaxFileSize {
			t.Fatalf("wrong exact-limit body length: %d", len(body))
		}
		return domain.Avatar{ID: "a", Status: domain.StatusProcessing}, nil
	}}
	w := multipartRequest(t, testHandler(f), "/api/v1/avatars", "owner", "file", make([]byte, domain.MaxFileSize))
	requireStatus(t, w, http.StatusCreated)
}

func TestFormatQueryIsValidatedAndPassedToService(t *testing.T) {
	for _, format := range []string{"jpeg", "png", "webp"} {
		t.Run(format, func(t *testing.T) {
			f := &fakeService{formatted: func(_ context.Context, id, size, got string) (domain.Avatar, io.ReadCloser, string, error) {
				if id != "a" || size != "100x100" || got != format {
					t.Fatalf("wrong conversion arguments: %q %q %q", id, size, got)
				}
				return domain.Avatar{ID: "a", Size: 9}, io.NopCloser(strings.NewReader("converted")), "image/" + format, nil
			}}
			w := request(testHandler(f), http.MethodGet, "/api/v1/avatars/a?size=100x100&format="+format, "", nil)
			requireStatus(t, w, http.StatusOK)
			if w.Body.String() != "converted" || w.Header().Get("Content-Type") != "image/"+format || w.Header().Get("Content-Length") != "9" {
				t.Fatalf("wrong converted response: %v %s", w.Header(), w.Body)
			}
			if !strings.Contains(w.Header().Get("ETag"), "-"+format+"-") {
				t.Fatal("ETag must distinguish formats")
			}
		})
	}
	requireStatus(t, request(testHandler(&fakeService{}), http.MethodGet, "/api/v1/avatars/a?format=gif", "", nil), http.StatusBadRequest)
}
