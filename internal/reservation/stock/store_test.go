package stock

import (
	"errors"
	"testing"

	"github.com/google/uuid"
)

func TestMapReserveResult(t *testing.T) {
	tests := []struct {
		name    string
		code    int64
		wantRem int32
		wantErr error
	}{
		{name: "remaining 99", code: 99, wantRem: 99},
		{name: "remaining 0 (last ticket)", code: 0, wantRem: 0},
		{name: "-1 maps to ErrSoldOut", code: -1, wantErr: ErrSoldOut},
		{name: "-2 maps to ErrStockNotInitialized", code: -2, wantErr: ErrStockNotInitialized},
		{name: "-3 maps to ErrInvalidQuantity", code: -3, wantErr: ErrInvalidQuantity},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			rem, err := mapReserveResult(tc.code)
			if tc.wantErr != nil {
				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("expected %v, got %v", tc.wantErr, err)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if rem != tc.wantRem {
				t.Fatalf("expected %d, got %d", tc.wantRem, rem)
			}
		})
	}
}

func TestMapReleaseResult(t *testing.T) {
	tests := []struct {
		name         string
		code         int64
		wantRem      int32
		wantReleased bool
		wantErr      error
	}{
		{name: "released successfully", code: 50, wantRem: 50, wantReleased: true},
		{name: "-2 maps to ErrStockNotInitialized", code: -2, wantErr: ErrStockNotInitialized},
		{name: "-3 maps to ErrInvalidQuantity", code: -3, wantErr: ErrInvalidQuantity},
		{name: "-4 maps to idempotent already released", code: -4, wantRem: 0, wantReleased: false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			rem, released, err := mapReleaseResult(tc.code)
			if tc.wantErr != nil {
				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("expected %v, got %v", tc.wantErr, err)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if rem != tc.wantRem || released != tc.wantReleased {
				t.Fatalf("expected (%d, %v), got (%d, %v)", tc.wantRem, tc.wantReleased, rem, released)
			}
		})
	}
}

func TestKeyFormats(t *testing.T) {
	id := uuid.MustParse("11111111-1111-1111-1111-111111111111")
	if got := Key(id); got != "stock:11111111-1111-1111-1111-111111111111" {
		t.Fatalf("unexpected Key: %q", got)
	}
	if got := ReleaseMarkerKey(id); got != "released:11111111-1111-1111-1111-111111111111" {
		t.Fatalf("unexpected ReleaseMarkerKey: %q", got)
	}
}
