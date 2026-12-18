package openai

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestEmbedderBatchesAndOrders(t *testing.T) {
	var calls int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		var in struct {
			Model      string   `json:"model"`
			Input      []string `json:"input"`
			Dimensions int      `json:"dimensions"`
		}
		_ = json.NewDecoder(r.Body).Decode(&in)
		if r.URL.Path != "/v1/embeddings" || in.Model != "m" || in.Dimensions != 3 || r.Header.Get("Authorization") != "Bearer k" {
			http.Error(w, `{"error":{"message":"bad"}}`, 400)
			return
		}
		type item struct {
			Index     int       `json:"index"`
			Embedding []float32 `json:"embedding"`
		}
		var data []item
		for i := len(in.Input) - 1; i >= 0; i-- { // 逆序返回，验证按 index 还原
			data = append(data, item{i, []float32{float32(len(in.Input[i])), 0, 1}})
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"data": data})
	}))
	defer srv.Close()
	e, _ := NewEmbedder(EmbedderConfig{BaseURL: srv.URL + "/v1/", APIKey: "k", Model: "m", Dimensions: 3, BatchSize: 2})
	vecs, err := e.Embed(context.Background(), []string{"a", "bb", "ccc"}, "")
	if err != nil {
		t.Fatal(err)
	}
	if calls != 2 || len(vecs) != 3 || vecs[0][0] != 1 || vecs[1][0] != 2 || vecs[2][0] != 3 {
		t.Fatalf("calls=%d vecs=%v", calls, vecs)
	}
	bad, _ := NewEmbedder(EmbedderConfig{BaseURL: srv.URL, APIKey: "x", Model: "m"})
	if _, err := bad.Embed(context.Background(), []string{"a"}, ""); !errors.Is(err, ErrBadRequest) && err == nil {
		t.Fatalf("err = %v", err)
	}
	if _, err := NewEmbedder(EmbedderConfig{}); err == nil {
		t.Fatal("config required")
	}
}
