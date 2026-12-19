package store

import "testing"

func TestActionAuditScopeIsOperator(t *testing.T) {
	tests := []struct {
		name  string
		scope ActionAuditScope
		want  bool
	}{
		{
			name:  "operator scope returns true",
			scope: OperatorActionAuditScope(),
			want:  true,
		},
		{
			name:  "tenant scope returns false",
			scope: TenantActionAuditScope(7),
			want:  false,
		},
		{
			name:  "zero scope returns false",
			scope: ActionAuditScope{},
			want:  false,
		},
		{
			name:  "invalid tenant scope returns false",
			scope: TenantActionAuditScope(0),
			want:  false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.scope.IsOperator(); got != tt.want {
				t.Fatalf("IsOperator() = %v, want %v", got, tt.want)
			}
		})
	}
}
