package btree

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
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
	root := filepath.Join("..", "..")
	if _, err := os.Stat(filepath.Join(root, "go.mod")); err != nil {
		t.Skip("the sources are not here")
	}
	known := map[string][]string{
		".": { // package anystore
			"openReserved",          // CloseSecond, or by the callers:
			"acquireCopyLock",       // CloseSecond, FileLock.Close
			"stagingOpenAsDatabase", // CloseSecond, OpenAsDatabase
			"reserveStaging",        // a new file (O_EXCL)
			"syncDir",               // a directory
		},
		"internal/btree": {
			// Of a file that can be a database:
			"pager.open",                        // closeFile
			"pager.headerErrorOfUnwritableFile", // leaveFile
			"readInitialHeader",                 // closeSecond
			"statThroughOpen",                   // closeSecond
			"pager.hasHotCreationJournal",       // closeSecond
			"pager.playbackCreationJournal",     // closeSecond
			// Of the files beside it, which are written:
			"openBeside",
			"pager.openCreationJournal", // deleted before, whatever it was
			"wal.open",
			"newPlatformShm",
			// Not of a database:
			"createTempFile",         // a new file (O_EXCL)
			"syncDir",                // a directory
			"pager.close",            // the log, for debugging
			"debug_trace_on.go:init", // the trace of a debug build
			// What the others open with:
			"defaultOpenFile",
			"osOpenFile",
		},
		"internal/durability/sentinel": {
			"SentinelTracker.MarkDirty", // a new file (O_EXCL)
		},
	}
	opens := map[string]bool{
		"osOpenFile": true, "openBeside": true, "openReserved": true,
		"os.Open": true, "os.OpenFile": true, "os.Create": true, "os.CreateTemp": true,
		"os.ReadFile": true, "os.WriteFile": true, "os.OpenRoot": true, "os.OpenInRoot": true,
		"syscall.Open": true, "syscall.Openat": true, "syscall.CreateFile": true,
		"unix.Open": true, "unix.Openat": true, "unix.Openat2": true, "windows.CreateFile": true,
	}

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
		look := func(name string, n ast.Node) {
			ast.Inspect(n, func(n ast.Node) bool {
				call, ok := n.(*ast.CallExpr)
				if ok && opens[calleeName(call)] && !slices.Contains(found[dir], name) {
					found[dir] = append(found[dir], name)
				}
				return true
			})
		}
		for _, decl := range file.Decls {
			switch decl := decl.(type) {
			case *ast.FuncDecl:
				name := funcName(decl)
				if name == "init" { // there can be more than one
					name = d.Name() + ":" + name
				}
				look(name, decl)
			case *ast.GenDecl:
				for _, spec := range decl.Specs {
					if v, ok := spec.(*ast.ValueSpec); ok {
						look(v.Names[0].Name, v)
					}
				}
			}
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

// calleeName is the name of the function a call names, with its package or variable.
func calleeName(call *ast.CallExpr) string {
	switch f := call.Fun.(type) {
	case *ast.Ident:
		return f.Name
	case *ast.SelectorExpr:
		if pkg, ok := f.X.(*ast.Ident); ok {
			return pkg.Name + "." + f.Sel.Name
		}
	}
	return ""
}

// funcName is the name of a function, with the type it is a method of.
func funcName(fn *ast.FuncDecl) string {
	if fn.Recv == nil {
		return fn.Name.Name
	}
	recv := fn.Recv.List[0].Type
	if star, ok := recv.(*ast.StarExpr); ok {
		recv = star.X
	}
	if id, ok := recv.(*ast.Ident); ok {
		return id.Name + "." + fn.Name.Name
	}
	return fn.Name.Name
}
