package config

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"testing"
)

func newAuthTestConfig(t *testing.T) *Config {
	t.Helper()
	Reset()
	SetConfigPath(t.TempDir())
	t.Cleanup(Reset)
	c := Get()
	c.UseAuth = true
	return c
}

// The API token authenticates the HTTP API surfaces only. VerifyAuth backs
// WebDAV, so it must keep rejecting the token no matter how it is presented.
func TestVerifyTokenIsNotAPassword(t *testing.T) {
	c := newAuthTestConfig(t)
	if err := c.SaveAuth(&Auth{APIToken: "tok"}); err != nil {
		t.Fatal(err)
	}

	if !VerifyToken("tok") {
		t.Error("VerifyToken rejected the configured token")
	}
	for _, candidate := range []string{"", "wrong", "to", "tok "} {
		if VerifyToken(candidate) {
			t.Errorf("VerifyToken(%q) accepted", candidate)
		}
	}
	for _, cred := range [][2]string{{"", "tok"}, {"tok", "tok"}, {"admin", "tok"}} {
		if VerifyAuth(cred[0], cred[1]) {
			t.Errorf("VerifyAuth(%q, %q) accepted the API token", cred[0], cred[1])
		}
	}

	// An unset token must never match an empty credential.
	if err := c.SaveAuth(&Auth{}); err != nil {
		t.Fatal(err)
	}
	if VerifyToken("") || VerifyAuth("", "") {
		t.Error("an empty credential authenticated with no token configured")
	}

	// With auth disabled there is no token to match.
	if err := c.SaveAuth(&Auth{APIToken: "tok"}); err != nil {
		t.Fatal(err)
	}
	c.UseAuth = false
	if VerifyToken("tok") {
		t.Error("VerifyToken accepted a token while auth is disabled")
	}
}

// TestVerifyTokenComparesInConstantTime is a code-level assertion: the token
// comparison in VerifyToken must go through subtle.ConstantTimeCompare, and no
// ==/!= may touch the supplied or stored token except the emptiness checks.
// A plain == leaks, through timing, how long a prefix of the guess is right.
func TestVerifyTokenComparesInConstantTime(t *testing.T) {
	fn := findFunc(t, "auth.go", "VerifyToken")
	if !callsSelector(fn, "subtle", "ConstantTimeCompare") {
		t.Fatal("VerifyToken does not call subtle.ConstantTimeCompare")
	}
	if expr := secretEquality(fn, map[string]bool{"token": true, "APIToken": true}); expr != "" {
		t.Fatalf("VerifyToken compares a token with ==/!= (%s); use subtle.ConstantTimeCompare", expr)
	}
}

func TestSetCredentialsKeepsTokenAndClosesRegistration(t *testing.T) {
	c := newAuthTestConfig(t)
	if err := c.SaveAuth(&Auth{APIToken: "tok"}); err != nil {
		t.Fatal(err)
	}
	if !c.NeedsAuth() {
		t.Fatal("NeedsAuth() = false before any password exists")
	}

	for _, cred := range [][2]string{{"", "hunter2"}, {"admin", ""}} {
		if err := c.SetCredentials(cred[0], cred[1]); err == nil {
			t.Errorf("SetCredentials(%q, %q) accepted an empty field", cred[0], cred[1])
		}
	}
	if err := c.SetCredentials("admin", "hunter2"); err != nil {
		t.Fatal(err)
	}
	if got := c.GetAuth().APIToken; got != "tok" {
		t.Errorf("APIToken = %q, want the existing token kept", got)
	}
	if !VerifyAuth("admin", "hunter2") {
		t.Error("the stored password does not verify")
	}
	if c.NeedsAuth() {
		t.Error("NeedsAuth() = true after credentials were set")
	}

	// Enabling auth from off must load auth.json rather than start from an
	// empty Auth, or the stored API token would be dropped.
	c.UseAuth = false
	c.Auth = nil
	if err := c.SetCredentials("admin", "hunter3"); err != nil {
		t.Fatal(err)
	}
	if !c.UseAuth {
		t.Error("UseAuth = false after setting credentials")
	}
	if got := c.GetAuth().APIToken; got != "tok" {
		t.Errorf("APIToken = %q after enabling auth, want %q", got, "tok")
	}
}

// NeedsAuth gates /register. It must read auth.json itself: a Config whose
// in-memory Auth was never loaded must not report "no credential yet" while
// a credential sits on disk.
func TestNeedsAuthLoadsCredentialsFromDisk(t *testing.T) {
	c := newAuthTestConfig(t)
	if err := c.SetCredentials("admin", "hunter2"); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(c.AuthFile()); err != nil {
		t.Fatal(err)
	}
	c.Auth = nil
	if c.NeedsAuth() {
		t.Fatal("NeedsAuth() = true with credentials stored in auth.json")
	}
	c.UseAuth = false
	if c.NeedsAuth() {
		t.Fatal("NeedsAuth() = true with auth disabled")
	}
}

func findFunc(t *testing.T, file, name string) *ast.FuncDecl {
	t.Helper()
	parsed, err := parser.ParseFile(token.NewFileSet(), file, nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	for _, decl := range parsed.Decls {
		if fn, ok := decl.(*ast.FuncDecl); ok && fn.Name.Name == name {
			return fn
		}
	}
	t.Fatalf("%s not found in %s", name, file)
	return nil
}

func callsSelector(fn *ast.FuncDecl, pkg, name string) bool {
	found := false
	ast.Inspect(fn, func(n ast.Node) bool {
		call, ok := n.(*ast.CallExpr)
		if !ok {
			return true
		}
		if sel, ok := call.Fun.(*ast.SelectorExpr); ok && sel.Sel.Name == name {
			if id, ok := sel.X.(*ast.Ident); ok && id.Name == pkg {
				found = true
			}
		}
		return true
	})
	return found
}

// secretEquality returns the first ==/!= with an operand that mentions a secret
// name (outside a subtle.ConstantTimeCompare call), unless the other side is
// the empty string literal. It returns "" when there is none.
func secretEquality(fn *ast.FuncDecl, secrets map[string]bool) string {
	mentions := func(e ast.Expr) bool {
		hit := false
		ast.Inspect(e, func(n ast.Node) bool {
			switch v := n.(type) {
			case *ast.CallExpr:
				if sel, ok := v.Fun.(*ast.SelectorExpr); ok && sel.Sel.Name == "ConstantTimeCompare" {
					return false
				}
			case *ast.Ident:
				hit = hit || secrets[v.Name]
			case *ast.SelectorExpr:
				hit = hit || secrets[v.Sel.Name]
			}
			return true
		})
		return hit
	}
	isEmptyLit := func(e ast.Expr) bool {
		lit, ok := e.(*ast.BasicLit)
		return ok && (lit.Value == `""` || lit.Value == "``")
	}
	found := ""
	ast.Inspect(fn, func(n ast.Node) bool {
		bin, ok := n.(*ast.BinaryExpr)
		if !ok || (bin.Op != token.EQL && bin.Op != token.NEQ) || found != "" {
			return true
		}
		if isEmptyLit(bin.X) || isEmptyLit(bin.Y) {
			return true
		}
		if mentions(bin.X) || mentions(bin.Y) {
			found = bin.Op.String()
		}
		return true
	})
	return found
}
