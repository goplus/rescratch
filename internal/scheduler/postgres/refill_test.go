package postgres

import (
	"testing"
)

func TestRefillReadyRejectsInvalidWatermarks(t *testing.T) {
	c, _ := fixture(t)
	if _, err := c.RefillReady(t.Context(), 10, 5, 1, 20, nil); err == nil {
		t.Fatal("invalid watermark accepted")
	}
	if _, err := c.RefillReady(t.Context(), 1, 2, 0, 2, nil); err == nil {
		t.Fatal("invalid batch size accepted")
	}
}

func TestRefillReadySkipsWhenWatermarkIsMet(t *testing.T) {
	c, _ := fixture(t)
	if _, err := c.RefillReady(t.Context(), 0, 2, 1, 2, nil); err != nil {
		t.Fatal(err)
	}
}
