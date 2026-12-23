package metrics

import (
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/glide-im/glide/pkg/messages"
)

func TestMetricActionUsesBoundedValues(t *testing.T) {
	if got := MetricAction(messages.ActionChatMessage); got != messages.ActionChatMessage {
		t.Fatalf("known action = %q", got)
	}
	if got := MetricAction("user-controlled-action"); got != "unknown" {
		t.Fatalf("unknown action = %q, want unknown", got)
	}
	if got := MetricAction("10001-private-message-id"); got != "unknown" {
		t.Fatalf("high-cardinality action = %q, want unknown", got)
	}
}

func TestHandlerExposesGoAndGlideMetrics(t *testing.T) {
	request := httptest.NewRequest("GET", "/metrics", nil)
	response := httptest.NewRecorder()
	Handler().ServeHTTP(response, request)
	if response.Code != 200 {
		t.Fatalf("status = %d", response.Code)
	}
	body := response.Body.String()
	for _, name := range []string{"go_goroutines", "glide_worker_pool_rejections_total"} {
		if !strings.Contains(body, name) {
			t.Fatalf("metrics response does not contain %s", name)
		}
	}
}
