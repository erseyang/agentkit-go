package qdrant

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"

	"go.qbxhub.com/agentkit-go/agenttest"
	"go.qbxhub.com/agentkit-go/core/knowledge"
)

// fakeQdrant 实现本包用到的 REST 子集，用于校验请求结构；真实服务见集成测试。
type fakeQdrant struct {
	mu      sync.Mutex
	exists  bool
	size    int
	indexes []string
	points  map[string]point
	apiKey  string
}

func (f *fakeQdrant) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.apiKey = r.Header.Get("api-key")
	ok := func(v any) { _ = json.NewEncoder(w).Encode(map[string]any{"result": v, "status": "ok"}) }
	p := strings.TrimPrefix(r.URL.Path, "/collections/kb")
	switch {
	case p == "" && r.Method == http.MethodGet:
		if !f.exists {
			w.WriteHeader(http.StatusNotFound)
			_ = json.NewEncoder(w).Encode(map[string]any{"status": map[string]any{"error": "Not found: Collection `kb` doesn't exist!"}})
			return
		}
		ok(map[string]any{})
	case p == "" && r.Method == http.MethodPut:
		var in struct {
			Vectors struct {
				Size     int    `json:"size"`
				Distance string `json:"distance"`
			} `json:"vectors"`
		}
		_ = json.NewDecoder(r.Body).Decode(&in)
		if in.Vectors.Distance != "Cosine" {
			http.Error(w, "distance", 400)
			return
		}
		f.exists, f.size = true, in.Vectors.Size
		ok(true)
	case p == "/index":
		var in struct {
			FieldName string `json:"field_name"`
		}
		_ = json.NewDecoder(r.Body).Decode(&in)
		f.indexes = append(f.indexes, in.FieldName)
		ok(map[string]any{})
	case p == "/points" && r.Method == http.MethodPut:
		var in struct {
			Points []point `json:"points"`
		}
		_ = json.NewDecoder(r.Body).Decode(&in)
		for _, pt := range in.Points {
			if len(pt.Vector) != f.size {
				w.WriteHeader(400)
				_ = json.NewEncoder(w).Encode(map[string]any{"status": map[string]any{"error": "Wrong input: Vector dimension error"}})
				return
			}
			f.points[pt.ID] = pt
		}
		ok(map[string]any{"status": "completed"})
	case p == "/points/query":
		var in struct {
			Query  []float32 `json:"query"`
			Limit  int       `json:"limit"`
			Filter *struct {
				Must []struct {
					Key   string `json:"key"`
					Match struct {
						Value string `json:"value"`
					} `json:"match"`
				} `json:"must"`
			} `json:"filter"`
			ScoreThreshold *float64 `json:"score_threshold"`
		}
		_ = json.NewDecoder(r.Body).Decode(&in)
		type hit struct {
			ID      string  `json:"id"`
			Score   float64 `json:"score"`
			Payload payload `json:"payload"`
		}
		var hits []hit
	next:
		for id, pt := range f.points {
			if in.Filter != nil {
				for _, m := range in.Filter.Must {
					if pt.Payload.Metadata[strings.TrimPrefix(m.Key, "metadata.")] != m.Match.Value {
						continue next
					}
				}
			}
			score := knowledge.Cosine(in.Query, pt.Vector, 0, 0)
			if in.ScoreThreshold != nil && score < *in.ScoreThreshold {
				continue
			}
			hits = append(hits, hit{id, score, pt.Payload})
		}
		slices.SortFunc(hits, func(a, b hit) int {
			if a.Score > b.Score {
				return -1
			}
			return 1
		})
		ok(map[string]any{"points": hits[:min(len(hits), in.Limit)]})
	case p == "/points/delete":
		var in struct {
			Filter struct {
				Must []struct {
					Key   string `json:"key"`
					Match struct {
						Any []string `json:"any"`
					} `json:"match"`
				} `json:"must"`
			} `json:"filter"`
		}
		_ = json.NewDecoder(r.Body).Decode(&in)
		for id, pt := range f.points {
			if in.Filter.Must[0].Key == "doc_id" && slices.Contains(in.Filter.Must[0].Match.Any, pt.Payload.DocID) {
				delete(f.points, id)
			}
		}
		ok(map[string]any{"status": "completed"})
	default:
		http.NotFound(w, r)
	}
}

func TestStoreContractAgainstFake(t *testing.T) {
	fake := &fakeQdrant{points: map[string]point{}}
	srv := httptest.NewServer(fake)
	defer srv.Close()
	s, err := New(Config{URL: srv.URL, Collection: "kb", Dimensions: 8, APIKey: "secret"})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := s.EnsureCollection(ctx); err != nil {
		t.Fatal(err)
	}
	if err := s.EnsureCollection(ctx); err != nil { // 已存在时不重复创建
		t.Fatal(err)
	}
	if err := s.CreateMetadataIndex(ctx, "tenant"); err != nil {
		t.Fatal(err)
	}
	if fake.size != 8 || fake.apiKey != "secret" || strings.Join(fake.indexes, ",") != "doc_id,metadata.tenant" {
		t.Fatalf("fake = size %d key %q indexes %v", fake.size, fake.apiKey, fake.indexes)
	}
	agenttest.VectorStoreContract{Store: s, Dim: 8}.Run(t)

	err = s.Upsert(ctx, []knowledge.Chunk{{ID: "x", DocID: "x", Text: "x"}}, [][]float32{{1, 2}})
	if e, ok := err.(*APIError); !ok || !strings.Contains(e.Message, "dimension") {
		t.Fatalf("err = %v", err)
	}
}

func TestPointIDDeterministicUUID(t *testing.T) {
	a, b := PointID("refund#0"), PointID("refund#0")
	if a != b || a == PointID("refund#1") || len(a) != 36 || a[14] != '5' {
		t.Fatalf("%s %s", a, b)
	}
	if _, err := New(Config{}); err == nil {
		t.Fatal("collection required")
	}
}
