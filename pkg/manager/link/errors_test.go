package link

import "testing"

func TestErrorCodeToLinkErrorRefetchesExpiredLinks(t *testing.T) {
	for _, code := range []string{"400", "403", "404", "410", "link_expired"} {
		if err := ErrorCodeToLinkError(code); !err.ShouldRefetch() {
			t.Errorf("code %s: category = %v, want refetchable", code, err.Category)
		}
	}
	if err := ErrorCodeToLinkError("link_not_found"); !err.IsPermanent() {
		t.Errorf("link_not_found: category = %v, want permanent", err.Category)
	}
}

func TestErrorCodeToLinkErrorRetriesServerAndUnknownCodes(t *testing.T) {
	for _, code := range []string{"500", "502", "504", "520", "525", "418", "some_new_code"} {
		if err := ErrorCodeToLinkError(code); !err.ShouldRetry() {
			t.Errorf("code %s: category = %v, want retryable", code, err.Category)
		}
	}
}
