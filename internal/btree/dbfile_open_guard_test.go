package btree

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestDBFileOpensAreKnown fails when the library opens a file at a new place. The
// close of a second descriptor of an open database drops a record lock of the
// process, which is the DB-file lock on Android, and no test sees that unless it
// asks from another process. So a function that opens a file which can be a
// database closes it with closeSecond or closeFile, and is listed here; one that
// opens another file is listed too.
func TestDBFileOpensAreKnown(t *testing.T) {
	known := map[string][]string{
		".": { // package anystore
			"openReserved",   // the copy lock, no database; the staging file, closed by OpenAsDatabase
			"reserveStaging", // a new file (O_EXCL)
			"syncDir",        // a directory
		},
		"internal/btree": {
			// Of a database:
			"pager.open",                        // closeFile
			"pager.headerErrorOfUnwritableFile", // closeFile
			"readInitialHeader",                 // closeSecond
			"statThroughOpen",                   // closeSecond
			// Not of a database:
			"openBeside",     // the files beside it
			"createTempFile", // a new file (O_EXCL)
			"syncDir",        // a directory
			"pager.close",    // the log, for debugging
			"init",           // the trace of a debug build
		},
		"internal/durability/sentinel": {
			"SentinelTracker.MarkDirty", // a new file (O_EXCL)
		},
	}
	opens := map[string]bool{
		"osOpenFile": true, "os.Open": true, "os.OpenFile": true, "os.Create": true,
		"os.CreateTemp": true, "os.ReadFile": true, "os.WriteFile": true, "syscall.Open": true,
	}

	root := filepath.Join("..", "..")
	found := map[string][]string{}
	fset := token.NewFileSet()
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		if d.IsDir() {
			// Programs and tests, which are not the library.
			if slices.Contains([]string{"cmd", "docs", "example", "test", "wasm"}, rel) || strings.HasPrefix(d.Name(), ".") && rel != "." {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		file, err := parser.ParseFile(fset, path, nil, 0)
		if err != nil {
			return err
		}
		dir := filepath.ToSlash(filepath.Dir(rel))
		for _, decl := range file.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || fn.Body == nil {
				continue
			}
			name := fn.Name.Name
			if fn.Recv != nil {
				recv := fn.Recv.List[0].Type
				if star, ok := recv.(*ast.StarExpr); ok {
					recv = star.X
				}
				if id, ok := recv.(*ast.Ident); ok {
					name = id.Name + "." + name
				}
			}
			ast.Inspect(fn.Body, func(n ast.Node) bool {
				call, ok := n.(*ast.CallExpr)
				if !ok {
					return true
				}
				callee := ""
				switch f := call.Fun.(type) {
				case *ast.Ident:
					callee = f.Name
				case *ast.SelectorExpr:
					if pkg, ok := f.X.(*ast.Ident); ok {
						callee = pkg.Name + "." + f.Sel.Name
					}
				}
				if opens[callee] && name != "osOpenFile" && !slices.Contains(found[dir], name) {
					found[dir] = append(found[dir], name)
				}
				return true
			})
		}
		return nil
	})
	require.NoError(t, err)
	for dir := range found {
		assert.Contains(t, known, dir, "a package that opens files")
	}
	for dir, names := range known {
		assert.ElementsMatch(t, names, found[dir], "the functions of %s that open files", dir)
	}
}
