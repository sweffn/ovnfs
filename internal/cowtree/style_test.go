package cowtree

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"strings"
	"testing"
)

// TestStyle holds the package to the rules of TigerStyle that a parser can
// check: no function over 70 lines, none that calls itself, and two
// assertions per function on average.
func TestStyle(t *testing.T) {
	const functionLinesMax, assertionsPerFunctionMin = 70, 2.0
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	files := token.NewFileSet()
	functions, assertions := 0, 0
	for _, entry := range entries {
		if !strings.HasSuffix(entry.Name(), ".go") || strings.HasSuffix(entry.Name(), "_test.go") {
			continue
		}
		file, err := parser.ParseFile(files, entry.Name(), nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, decl := range file.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || fn.Body == nil {
				continue
			}
			functions++
			if lines := files.Position(fn.End()).Line - files.Position(fn.Pos()).Line + 1; lines > functionLinesMax {
				t.Errorf("%s is %d lines, over %d", fn.Name.Name, lines, functionLinesMax)
			}
			calls, itself := callsIn(fn)
			assertions += calls
			if itself {
				t.Errorf("%s calls itself", fn.Name.Name)
			}
		}
	}
	if density := float64(assertions) / float64(functions); density < assertionsPerFunctionMin {
		t.Errorf("%d assertions in %d functions: %.2f each, under %.1f", assertions, functions, density, assertionsPerFunctionMin)
	}
}

// callsIn counts the assertions in fn and reports whether fn calls itself: a
// function by its name, a method by its name on its own receiver.
func callsIn(fn *ast.FuncDecl) (assertions int, itself bool) {
	receiver := ""
	if fn.Recv != nil && len(fn.Recv.List[0].Names) == 1 {
		receiver = fn.Recv.List[0].Names[0].Name
	}
	ast.Inspect(fn.Body, func(node ast.Node) bool {
		call, ok := node.(*ast.CallExpr)
		if !ok {
			return true
		}
		switch called := call.Fun.(type) {
		case *ast.Ident:
			if called.Name == "assert" {
				assertions++
			}
			itself = itself || (fn.Recv == nil && called.Name == fn.Name.Name)
		case *ast.SelectorExpr:
			on, ok := called.X.(*ast.Ident)
			itself = itself || (ok && receiver != "" && on.Name == receiver && called.Sel.Name == fn.Name.Name)
		}
		return true
	})
	return assertions, itself
}
