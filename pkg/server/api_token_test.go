package server

import (
	"go/ast"
	"go/parser"
	"go/token"
	"net/http/httptest"
	"testing"

	"github.com/sirrobot01/decypharr/internal/config"
)

// TestAPITokenCheckIsConstantTime is a code-level assertion: the web API's
// bearer check must delegate to config.VerifyToken (constant time) and must not
// compare the stored token itself.
func TestAPITokenCheckIsConstantTime(t *testing.T) {
	parsed, err := parser.ParseFile(token.NewFileSet(), "auth.go", nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	var fn *ast.FuncDecl
	for _, decl := range parsed.Decls {
		if f, ok := decl.(*ast.FuncDecl); ok && f.Name.Name == "isValidAPIToken" {
			fn = f
		}
	}
	if fn == nil {
		t.Fatal("isValidAPIToken not found")
	}
	delegates, compares := false, false
	ast.Inspect(fn, func(n ast.Node) bool {
		switch v := n.(type) {
		case *ast.CallExpr:
			if sel, ok := v.Fun.(*ast.SelectorExpr); ok && sel.Sel.Name == "VerifyToken" {
				if id, ok := sel.X.(*ast.Ident); ok && id.Name == "config" {
					delegates = true
				}
			}
		case *ast.SelectorExpr:
			if v.Sel.Name == "APIToken" {
				compares = true
			}
		}
		return true
	})
	if !delegates {
		t.Fatal("isValidAPIToken does not delegate to config.VerifyToken")
	}
	if compares {
		t.Fatal("isValidAPIToken reads APIToken directly instead of using config.VerifyToken")
	}
}

func TestAPITokenCheck(t *testing.T) {
	config.Reset()
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	cfg := config.Get()
	cfg.UseAuth = true
	if err := cfg.SaveAuth(&config.Auth{Username: "admin", Password: "x", APIToken: "server-token"}); err != nil {
		t.Fatal(err)
	}
	s := &Server{}
	for header, want := range map[string]bool{
		"Bearer server-token": true,
		"Token server-token":  true,
		"Bearer wrong":        false,
		"Bearer ":             false,
		"server-token":        false,
		"":                    false,
	} {
		req := httptest.NewRequest("GET", "/api/arrs", nil)
		if header != "" {
			req.Header.Set("Authorization", header)
		}
		if got := s.isValidAPIToken(req); got != want {
			t.Errorf("isValidAPIToken(%q) = %v, want %v", header, got, want)
		}
	}
}
