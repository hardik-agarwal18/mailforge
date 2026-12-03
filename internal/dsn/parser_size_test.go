package dsn

import (
	"errors"
	"testing"
)

func TestValidateReportSize(t *testing.T) {
	tests := []struct {
		name    string
		raw     []byte
		wantErr bool
	}{
		{name: "empty", raw: nil, wantErr: true},
		{name: "within limit", raw: make([]byte, MaxReportBytes)},
		{name: "over limit", raw: make([]byte, MaxReportBytes+1), wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := ValidateReportSize(tt.raw)
			if (err != nil) != tt.wantErr {
				t.Fatalf("ValidateReportSize() error = %v, wantErr %t", err, tt.wantErr)
			}
			if tt.wantErr && !errors.Is(err, ErrInvalidReport) {
				t.Fatalf("ValidateReportSize() error = %v, want ErrInvalidReport", err)
			}
		})
	}
}
