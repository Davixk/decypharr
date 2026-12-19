package arr

import (
	"go/ast"
	"go/parser"
	"go/token"
	"testing"
)

// TestArrTokenCompareIsConstantTime is a code-level assertion: saved arr
// tokens are compared through subtle.ConstantTimeCompare, and MatchCredentials
// and savedInConfig never compare tokens themselves.
func TestArrTokenCompareIsConstantTime(t *testing.T) {
	parsed, err := parser.ParseFile(token.NewFileSet(), "arr.go", nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	funcs := map[string]*ast.FuncDecl{}
	for _, decl := range parsed.Decls {
		if fn, ok := decl.(*ast.FuncDecl); ok {
			funcs[fn.Name.Name] = fn
		}
	}
	eq := funcs["tokensEqual"]
	if eq == nil {
		t.Fatal("tokensEqual not found")
	}
	constantTime := false
	ast.Inspect(eq, func(n ast.Node) bool {
		if call, ok := n.(*ast.CallExpr); ok {
			if sel, ok := call.Fun.(*ast.SelectorExpr); ok && sel.Sel.Name == "ConstantTimeCompare" {
				constantTime = true
			}
		}
		if bin, ok := n.(*ast.BinaryExpr); ok && (bin.Op == token.EQL || bin.Op == token.NEQ) {
			if lit, ok := bin.Y.(*ast.BasicLit); !ok || lit.Value != `""` {
				if _, isCall := bin.X.(*ast.CallExpr); !isCall {
					t.Errorf("tokensEqual compares with %s", bin.Op)
				}
			}
		}
		return true
	})
	if !constantTime {
		t.Fatal("tokensEqual does not use subtle.ConstantTimeCompare")
	}
	for _, name := range []string{"MatchCredentials", "savedInConfig"} {
		fn := funcs[name]
		if fn == nil {
			t.Fatalf("%s not found", name)
		}
		ast.Inspect(fn, func(n ast.Node) bool {
			if bin, ok := n.(*ast.BinaryExpr); ok && (bin.Op == token.EQL || bin.Op == token.NEQ) {
				if lit, ok := bin.Y.(*ast.BasicLit); ok && lit.Value == `""` {
					return true // emptiness check
				}
				for _, side := range []ast.Expr{bin.X, bin.Y} {
					if id, ok := side.(*ast.Ident); ok && id.Name == "token" {
						t.Errorf("%s compares the token with %s", name, bin.Op)
					}
					if sel, ok := side.(*ast.SelectorExpr); ok && sel.Sel.Name == "Token" {
						t.Errorf("%s compares a saved token with %s", name, bin.Op)
					}
				}
			}
			return true
		})
	}
}
