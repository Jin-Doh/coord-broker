package ssit

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"strings"
	"syscall"
)

// ErrSymlinkEscape is returned when a tree blob attempts to write or symlink outside dstDir.
var ErrSymlinkEscape = errors.New("ERR_SYMLINK_ESCAPE")

// FileCloner matches internal/cow's CloneFile signature via DI without creating a hard package import.
type FileCloner interface {
	CloneFile(src, dst string) error
}

// MaterializeOptions configures delta tree materialization into dstDir.
type MaterializeOptions struct {
	RepoRoot      string
	ShadowObjDir  string
	RealObjDir    string
	BaseTreeOID   string
	TargetTreeOID string
	DstDir        string
	Cloner        FileCloner
}

// MaterializeResult summarizes blobs written and removed in dstDir.
type MaterializeResult struct {
	WrittenPaths []string
	DeletedPaths []string
	BytesWritten int64
}

type rawDiffEntry struct {
	oldMode string
	newMode string
	oldOID  string
	newOID  string
	status  string
	path    string
}

func parseRawDiffTree(raw []byte) []rawDiffEntry {
	tokens := bytes.Split(raw, []byte{0})
	var out []rawDiffEntry
	for i := 0; i+1 < len(tokens); i += 2 {
		meta := string(tokens[i])
		if !strings.HasPrefix(meta, ":") {
			continue
		}
		fields := strings.Fields(meta[1:])
		if len(fields) < 5 {
			continue
		}
		p := normalizeRelPath(string(tokens[i+1]))
		if p == "" {
			continue
		}
		out = append(out, rawDiffEntry{
			oldMode: fields[0],
			newMode: fields[1],
			oldOID:  fields[2],
			newOID:  fields[3],
			status:  fields[4],
			path:    p,
		})
	}
	return out
}

func validateRelSafe(rel string) error {
	if rel == "" {
		return fmt.Errorf("%w: empty relative path", ErrSymlinkEscape)
	}
	if strings.HasPrefix(rel, "/") || strings.ContainsRune(rel, 0) {
		return fmt.Errorf("%w: absolute or NUL path %q", ErrSymlinkEscape, rel)
	}
	cleaned := path.Clean(strings.ReplaceAll(rel, "\\", "/"))
	if cleaned == "." || cleaned == ".." || strings.HasPrefix(cleaned, "../") {
		return fmt.Errorf("%w: path escapes root %q", ErrSymlinkEscape, rel)
	}
	for _, seg := range strings.Split(cleaned, "/") {
		if seg == ".git" {
			return fmt.Errorf("%w: refusing to write inside .git (%q)", ErrSymlinkEscape, rel)
		}
	}
	return nil
}

func validateSymlinkTarget(relPath, target string) error {
	if target == "" || strings.ContainsRune(target, 0) {
		return fmt.Errorf("%w: invalid symlink target for %q", ErrSymlinkEscape, relPath)
	}
	if strings.HasPrefix(target, "/") || filepath.IsAbs(target) {
		return fmt.Errorf("%w: absolute symlink target %q at %q", ErrSymlinkEscape, target, relPath)
	}
	baseDir := path.Dir(relPath)
	resolved := path.Clean(path.Join(baseDir, target))
	if resolved == ".." || strings.HasPrefix(resolved, "../") || strings.HasPrefix(resolved, "/") {
		return fmt.Errorf("%w: symlink %q -> %q escapes dstDir", ErrSymlinkEscape, relPath, target)
	}
	return nil
}

func ensureNoSymlinkParents(dstRoot, rel string) error {
	parts := strings.Split(path.Dir(rel), "/")
	cur := dstRoot
	for _, seg := range parts {
		if seg == "" || seg == "." {
			continue
		}
		cur = filepath.Join(cur, seg)
		fi, err := os.Lstat(cur)
		if err != nil {
			if os.IsNotExist(err) {
				if mkErr := os.Mkdir(cur, 0o755); mkErr != nil && !os.IsExist(mkErr) {
					return mkErr
				}
				continue
			}
			return err
		}
		if fi.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("%w: parent path %q is a symlink", ErrSymlinkEscape, cur)
		}
		if !fi.IsDir() {
			return fmt.Errorf("%w: parent path %q is not a directory", ErrSymlinkEscape, cur)
		}
	}
	return nil
}

// TreeMaterializer writes only changed blobs between BaseTreeOID and TargetTreeOID into DstDir
// using O_NOFOLLOW and strict symlink containment checks (rejecting 120000 escape blobs).
type TreeMaterializer struct{}

// NewTreeMaterializer constructs a TreeMaterializer.
func NewTreeMaterializer() *TreeMaterializer { return &TreeMaterializer{} }

// Materialize applies only the tree delta from BaseTreeOID to TargetTreeOID into DstDir.
func (m *TreeMaterializer) Materialize(ctx context.Context, opts MaterializeOptions) (MaterializeResult, error) {
	if strings.TrimSpace(opts.RepoRoot) == "" || strings.TrimSpace(opts.DstDir) == "" {
		return MaterializeResult{}, errors.New("RepoRoot and DstDir are required")
	}
	if strings.TrimSpace(opts.TargetTreeOID) == "" {
		return MaterializeResult{}, errors.New("TargetTreeOID is required")
	}
	if opts.BaseTreeOID == opts.TargetTreeOID {
		return MaterializeResult{}, nil
	}

	dstRoot := canonicalPath(opts.DstDir)
	if err := os.MkdirAll(dstRoot, 0o755); err != nil {
		return MaterializeResult{}, fmt.Errorf("create dstDir %s: %w", dstRoot, err)
	}

	var env []string
	if opts.ShadowObjDir != "" {
		env = append(env, "GIT_OBJECT_DIRECTORY="+opts.ShadowObjDir)
		if opts.RealObjDir != "" {
			env = append(env, "GIT_ALTERNATE_OBJECT_DIRECTORIES="+opts.RealObjDir)
		}
	}

	var diffRaw []byte
	var err error
	if strings.TrimSpace(opts.BaseTreeOID) == "" {
		// Full tree export.
		out, stderr, _, rerr := runGitEnv(ctx, opts.RepoRoot, env, nil, "ls-tree", "-r", "-z", opts.TargetTreeOID)
		if rerr != nil {
			return MaterializeResult{}, fmt.Errorf("ls-tree %s: %w (%s)", opts.TargetTreeOID, rerr, strings.TrimSpace(string(stderr)))
		}
		var entries []rawDiffEntry
		for _, rec := range bytes.Split(out, []byte{0}) {
			if len(rec) == 0 {
				continue
			}
			tab := bytes.IndexByte(rec, '\t')
			if tab < 0 {
				continue
			}
			fields := strings.Fields(string(rec[:tab]))
			if len(fields) < 3 {
				continue
			}
			entries = append(entries, rawDiffEntry{
				newMode: fields[0],
				newOID:  fields[2],
				status:  "A",
				path:    normalizeRelPath(string(rec[tab+1:])),
			})
		}
		return m.applyEntries(ctx, opts, dstRoot, env, entries)
	}

	diffRaw, stderr, _, err := runGitEnv(ctx, opts.RepoRoot, env, nil, "diff-tree", "-r", "-z", "--raw", "--no-renames", opts.BaseTreeOID, opts.TargetTreeOID)
	if err != nil {
		return MaterializeResult{}, fmt.Errorf("diff-tree %s %s: %w (%s)", opts.BaseTreeOID, opts.TargetTreeOID, err, strings.TrimSpace(string(stderr)))
	}
	return m.applyEntries(ctx, opts, dstRoot, env, parseRawDiffTree(diffRaw))
}

func (m *TreeMaterializer) applyEntries(ctx context.Context, opts MaterializeOptions, dstRoot string, env []string, entries []rawDiffEntry) (MaterializeResult, error) {
	var res MaterializeResult
	for _, entry := range entries {
		if err := validateRelSafe(entry.path); err != nil {
			return res, err
		}
		dstPath := filepath.Join(dstRoot, filepath.FromSlash(entry.path))

		if entry.status == "D" {
			if err := ensureNoSymlinkParents(dstRoot, entry.path); err != nil {
				return res, err
			}
			if fi, err := os.Lstat(dstPath); err == nil && !fi.IsDir() {
				if err := os.Remove(dstPath); err != nil {
					return res, fmt.Errorf("remove %s: %w", entry.path, err)
				}
				res.DeletedPaths = append(res.DeletedPaths, entry.path)
			}
			continue
		}

		// Read blob bytes from shadow object store.
		blob, stderr, _, err := runGitEnv(ctx, opts.RepoRoot, env, nil, "cat-file", "-p", entry.newOID)
		if err != nil {
			return res, fmt.Errorf("cat-file %s (%s): %w (%s)", entry.newOID, entry.path, err, strings.TrimSpace(string(stderr)))
		}

		if err := ensureNoSymlinkParents(dstRoot, entry.path); err != nil {
			return res, err
		}

		// Reject escaping 120000 symlink blobs unconditionally.
		if entry.newMode == "120000" {
			target := string(blob)
			if err := validateSymlinkTarget(entry.path, target); err != nil {
				return res, err
			}
			if fi, lerr := os.Lstat(dstPath); lerr == nil {
				if fi.Mode()&os.ModeSymlink != 0 || !fi.IsDir() {
					if err := os.Remove(dstPath); err != nil {
						return res, err
					}
				}
			}
			if err := os.Symlink(target, dstPath); err != nil {
				return res, fmt.Errorf("create safe symlink %s -> %s: %w", entry.path, target, err)
			}
			res.WrittenPaths = append(res.WrittenPaths, entry.path)
			res.BytesWritten += int64(len(blob))
			continue
		}

		// Reject writing through an existing symlink destination.
		if fi, lerr := os.Lstat(dstPath); lerr == nil && fi.Mode()&os.ModeSymlink != 0 {
			return res, fmt.Errorf("%w: destination %q is an existing symlink", ErrSymlinkEscape, entry.path)
		}

		perm := os.FileMode(0o644)
		if entry.newMode == "100755" {
			perm = 0o755
		}

		// Open with O_NOFOLLOW to close any TOCTOU symlink race at destination.
		f, err := os.OpenFile(dstPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC|syscall.O_NOFOLLOW, perm)
		if err != nil {
			if errors.Is(err, syscall.ELOOP) {
				return res, fmt.Errorf("%w: O_NOFOLLOW rejected symlink at %q", ErrSymlinkEscape, entry.path)
			}
			return res, fmt.Errorf("open %s with O_NOFOLLOW: %w", entry.path, err)
		}
		if _, err := f.Write(blob); err != nil {
			_ = f.Close()
			return res, fmt.Errorf("write %s: %w", entry.path, err)
		}
		if err := f.Close(); err != nil {
			return res, fmt.Errorf("close %s: %w", entry.path, err)
		}
		if err := os.Chmod(dstPath, perm); err != nil {
			return res, fmt.Errorf("chmod %s: %w", entry.path, err)
		}

		res.WrittenPaths = append(res.WrittenPaths, entry.path)
		res.BytesWritten += int64(len(blob))
	}
	return res, nil
}
