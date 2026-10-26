package runtime

import (
	"fmt"
	"os"
	"path/filepath"
)

// CommitFile replaces dir/name with data using the durability sequence the
// storage engine uses: exclusive temp in the same directory, full write,
// file sync, close, rename, parent directory sync. It never retries and never
// keeps a backup. A non-nil error with installed true means the new content is
// visible but its survival of a crash could not be confirmed, so it is reported
// as unknown rather than as "not committed".
func CommitFile(dir, name string, data []byte, perm os.FileMode) (installed bool, err error) {
	if name == "" || name == "." || name == ".." || filepath.Base(name) != name {
		return false, fmt.Errorf("invalid file name %q", name)
	}
	tmp, err := os.CreateTemp(dir, "."+name+".tmp-*")
	if err != nil {
		return false, err
	}
	tmpName := tmp.Name()
	removeTmp := true
	defer func() {
		if removeTmp {
			_ = os.Remove(tmpName)
		}
	}()
	if err := tmp.Chmod(perm); err != nil {
		_ = tmp.Close()
		return false, err
	}
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return false, err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return false, err
	}
	if err := tmp.Close(); err != nil {
		return false, err
	}
	if err := os.Rename(tmpName, filepath.Join(dir, name)); err != nil {
		return false, err
	}
	removeTmp = false
	if err := syncDir(dir); err != nil {
		return true, err
	}
	return true, nil
}

func syncDir(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	return f.Sync()
}

// MkdirDurable creates dir when it is missing and flushes every new level plus
// the parent of the first created level, so a directory that is new to this
// process is durable before the first file commit inside it. An existing
// directory is left untouched.
func MkdirDurable(dir string) error {
	dir = filepath.Clean(dir)
	if info, err := os.Stat(dir); err == nil {
		if !info.IsDir() {
			return fmt.Errorf("%q is not a directory", dir)
		}
		return nil
	} else if !os.IsNotExist(err) {
		return err
	}

	var missing []string
	for d := dir; ; d = filepath.Dir(d) {
		if _, err := os.Stat(d); err == nil {
			break
		} else if !os.IsNotExist(err) {
			return err
		}
		missing = append(missing, d)
		if parent := filepath.Dir(d); parent == d {
			break
		}
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	// Deepest first: every level's entry lands in its parent, so a parent is
	// flushed only after all of its newly created children.
	for i := len(missing) - 1; i >= 0; i-- {
		if err := syncDir(missing[i]); err != nil {
			return err
		}
	}
	// The parent of the first created level already existed; flush it too so the
	// first new entry is durable even when the top missing level was created by
	// this call.
	return syncDir(filepath.Dir(missing[len(missing)-1]))
}
