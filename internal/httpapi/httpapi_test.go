package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/yashpatilofficial/acme-app/internal/store"
)

type fakeItems struct {
	items []store.Item
	fail  bool
}

func (f *fakeItems) CreateItem(_ context.Context, name string, qty int) (store.Item, error) {
	if f.fail {
		return store.Item{}, errors.New("db down")
	}
	it := store.Item{ID: int64(len(f.items) + 1), Name: name, Quantity: qty, CreatedAt: time.Now()}
	f.items = append(f.items, it)
	return it, nil
}

func (f *fakeItems) GetItem(_ context.Context, id int64) (store.Item, error) {
	for _, it := range f.items {
		if it.ID == id {
			return it, nil
		}
	}
	return store.Item{}, store.ErrNotFound
}

func (f *fakeItems) ListItems(_ context.Context, limit int) ([]store.Item, error) {
	if len(f.items) < limit {
		return f.items, nil
	}
	return f.items[:limit], nil
}

type fakePub struct {
	published []store.Item
	fail      bool
}

func (p *fakePub) PublishItemCreated(_ context.Context, it store.Item) error {
	if p.fail {
		return errors.New("kafka down")
	}
	p.published = append(p.published, it)
	return nil
}

func newAPI(items *fakeItems, pub *fakePub) (*API, http.Handler) {
	a := New(items, pub, "v-test", slog.New(slog.NewTextHandler(io.Discard, nil)), prometheus.NewRegistry())
	return a, a.Router()
}

func do(h http.Handler, method, path, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func TestCreateItemStoresAndPublishes(t *testing.T) {
	items, pub := &fakeItems{}, &fakePub{}
	_, h := newAPI(items, pub)

	rec := do(h, http.MethodPost, "/items", `{"name":" probe ","quantity":2}`)
	if rec.Code != http.StatusCreated {
		t.Fatalf("status %d, body %s", rec.Code, rec.Body)
	}
	if rec.Header().Get("X-Acme-Version") != "v-test" {
		t.Fatalf("missing version header")
	}
	if rec.Header().Get("X-Request-Id") == "" {
		t.Fatalf("missing request ID header")
	}
	var got store.Item
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if got.Name != "probe" || len(pub.published) != 1 || pub.published[0].ID != got.ID {
		t.Fatalf("item not stored/published correctly: %+v, published=%v", got, pub.published)
	}
}

func TestCreateItemValidation(t *testing.T) {
	_, h := newAPI(&fakeItems{}, &fakePub{})
	for _, body := range []string{`{`, `{"name":"","quantity":1}`, `{"name":"x","quantity":-1}`, `{"name":"x","quantity":1,"extra":true}`} {
		if rec := do(h, http.MethodPost, "/items", body); rec.Code != http.StatusBadRequest {
			t.Errorf("body %s: want 400, got %d", body, rec.Code)
		}
	}
}

func TestPublishFailureIsCountedNotFatal(t *testing.T) {
	a, h := newAPI(&fakeItems{}, &fakePub{fail: true})
	if rec := do(h, http.MethodPost, "/items", `{"name":"x","quantity":1}`); rec.Code != http.StatusCreated {
		t.Fatalf("want 201 when publish fails after commit, got %d", rec.Code)
	}
	if n := testutil.ToFloat64(a.publishF); n != 1 {
		t.Fatalf("publish failure counter = %v, want 1", n)
	}
}

func TestStoreFailureIs500(t *testing.T) {
	_, h := newAPI(&fakeItems{fail: true}, &fakePub{})
	if rec := do(h, http.MethodPost, "/items", `{"name":"x","quantity":1}`); rec.Code != http.StatusInternalServerError {
		t.Fatalf("want 500, got %d", rec.Code)
	}
}

func TestGetAndList(t *testing.T) {
	items := &fakeItems{}
	_, h := newAPI(items, &fakePub{})
	do(h, http.MethodPost, "/items", `{"name":"a","quantity":1}`)

	if rec := do(h, http.MethodGet, "/items/1", ""); rec.Code != http.StatusOK {
		t.Fatalf("get existing: %d", rec.Code)
	}
	if rec := do(h, http.MethodGet, "/items/99", ""); rec.Code != http.StatusNotFound {
		t.Fatalf("get missing: %d", rec.Code)
	}
	if rec := do(h, http.MethodGet, "/items/abc", ""); rec.Code != http.StatusBadRequest {
		t.Fatalf("get bad id: %d", rec.Code)
	}
	if rec := do(h, http.MethodGet, "/items?limit=0", ""); rec.Code != http.StatusBadRequest {
		t.Fatalf("bad limit: %d", rec.Code)
	}
	rec := do(h, http.MethodGet, "/items", "")
	var list []store.Item
	_ = json.Unmarshal(rec.Body.Bytes(), &list)
	if len(list) != 1 {
		t.Fatalf("list len %d", len(list))
	}
}

func TestMetricsRecordRoutePattern(t *testing.T) {
	a, h := newAPI(&fakeItems{}, &fakePub{})
	do(h, http.MethodGet, "/items/42", "")
	if n := testutil.ToFloat64(a.requests.WithLabelValues("/items/{id}", "GET", "404")); n != 1 {
		t.Fatalf("expected route-pattern label, got count %v", n)
	}
}
