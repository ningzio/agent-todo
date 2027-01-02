// Package artifacts safely materializes attempt inputs and collects attempt
// outputs through the worker's existing Blob upload boundary.
package artifacts

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"syscall"
	"unicode"
)

var (
	// ErrIntegrity indicates attachment metadata does not match its content.
	ErrIntegrity = errors.New("artifact integrity check failed")
	// ErrSymlink indicates an output tree contains a symbolic link.
	ErrSymlink = errors.New("symbolic links are not allowed in artifact paths")
	// ErrQuota indicates a single artifact or the complete output set exceeds
	// the configured upload quota.
	ErrQuota = errors.New("artifact upload quota exceeded")
	// ErrUnsafePath indicates an input or output path is not a regular file
	// beneath its designated workspace directory.
	ErrUnsafePath = errors.New("artifact path is not a safe regular file")
	// ErrInputsExist prevents replacing a previous input set in the same attempt.
	ErrInputsExist = errors.New("artifact input directory already exists")
)

// Limits caps both one artifact and the complete transfer.
type Limits struct {
	MaxFileBytes  int64
	MaxTotalBytes int64
}

// Input describes a verified artifact reference to prefetch into .loom/inputs.
type Input struct {
	ArtifactID string `json:"artifact_id"`
	SHA256     string `json:"sha256"`
	SizeBytes  int64  `json:"size_bytes"`
	MediaType  string `json:"media_type"`
	Name       string `json:"name"`
}

// ManifestEntry records the local filename and immutable metadata for one
// prefetched input artifact.
type ManifestEntry struct {
	ArtifactID string `json:"artifact_id"`
	SHA256     string `json:"sha256"`
	SizeBytes  int64  `json:"size_bytes"`
	MediaType  string `json:"media_type"`
	Name       string `json:"name"`
}

// Manifest is written to .loom/inputs/manifest.json after all inputs pass
// integrity and quota checks.
type Manifest struct {
	Artifacts []ManifestEntry `json:"artifacts"`
}

// FetchFunc retrieves one artifact through the caller's existing authorized
// Blob or HTTP abstraction. It does not define a new transport protocol.
type FetchFunc func(context.Context, Input) (io.ReadCloser, error)

// UploadedArtifact is the metadata returned by the existing Blob upload API.
type UploadedArtifact struct {
	ArtifactID string
	SHA256     string
	SizeBytes  int64
	MediaType  string
}

// Reference is the attachment reference passed to a Result after upload.
type Reference struct {
	ArtifactID string `json:"artifact_id"`
	SHA256     string `json:"sha256"`
	SizeBytes  int64  `json:"size_bytes"`
	MediaType  string `json:"media_type"`
	Role       string `json:"role,omitempty"`
	Name       string `json:"name,omitempty"`
}

// UploadFunc uploads bytes through the existing Blob/HTTP interface and
// returns the artifact identity used by the later Result association.
type UploadFunc func(context.Context, string, []byte) (UploadedArtifact, error)

// PrepareInputs verifies and installs inputs into a new .loom/inputs directory.
// It sanitizes names, prefixes colliding names with artifact IDs, makes files
// read-only, and writes a manifest only after every input is verified.
func PrepareInputs(ctx context.Context, workspace string, inputs []Input, limits Limits, fetch FetchFunc) ([]ManifestEntry, error) {
	if err := validateLimits(limits); err != nil {
		return nil, err
	}
	if fetch == nil {
		return nil, errors.New("artifact fetch function is required")
	}
	loomDir, err := ensureLoomDirectory(workspace)
	if err != nil {
		return nil, err
	}
	inputsPath := filepath.Join(loomDir, "inputs")
	if _, err := os.Lstat(inputsPath); err == nil {
		return nil, ErrInputsExist
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("inspect input directory: %w", err)
	}

	ordered := append([]Input(nil), inputs...)
	sort.Slice(ordered, func(left, right int) bool {
		return ordered[left].ArtifactID < ordered[right].ArtifactID
	})
	names, err := inputNames(ordered)
	if err != nil {
		return nil, err
	}
	var total int64
	for _, input := range ordered {
		if err := validateInput(input); err != nil {
			return nil, err
		}
		if input.SizeBytes > limits.MaxFileBytes || input.SizeBytes > limits.MaxTotalBytes-total {
			return nil, ErrQuota
		}
		total += input.SizeBytes
	}

	staging, err := os.MkdirTemp(loomDir, ".inputs-stage-")
	if err != nil {
		return nil, fmt.Errorf("create staged input directory: %w", err)
	}
	defer func() { _ = os.RemoveAll(staging) }()
	if err := os.Chmod(staging, 0o700); err != nil {
		return nil, fmt.Errorf("secure staged input directory: %w", err)
	}

	entries := make([]ManifestEntry, 0, len(ordered))
	for index, input := range ordered {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		reader, err := fetch(ctx, input)
		if err != nil {
			return nil, fmt.Errorf("fetch artifact %q: %w", input.ArtifactID, err)
		}
		if reader == nil {
			return nil, fmt.Errorf("fetch artifact %q: empty response stream", input.ArtifactID)
		}
		entry, writeErr := writeVerifiedInput(ctx, staging, names[index], input, limits.MaxFileBytes, reader)
		closeErr := reader.Close()
		if writeErr != nil {
			return nil, writeErr
		}
		if closeErr != nil {
			return nil, fmt.Errorf("close artifact %q: %w", input.ArtifactID, closeErr)
		}
		entries = append(entries, entry)
	}
	manifest := Manifest{Artifacts: entries}
	if err := writeManifest(filepath.Join(staging, "manifest.json"), manifest); err != nil {
		return nil, fmt.Errorf("write artifact manifest: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := os.Rename(staging, inputsPath); err != nil {
		return nil, fmt.Errorf("publish prefetched inputs: %w", err)
	}
	return entries, nil
}

// CollectOutputs rejects symlinks and special files, checks all quotas before
// uploading any content, and returns artifact references for later Result
// association. The callback must use Loom's existing Blob/HTTP upload API.
func CollectOutputs(ctx context.Context, workspace string, limits Limits, upload UploadFunc) ([]Reference, error) {
	if err := validateLimits(limits); err != nil {
		return nil, err
	}
	if upload == nil {
		return nil, errors.New("artifact upload function is required")
	}
	rootFD, exists, err := openOutputsDirectory(workspace)
	if err != nil || !exists {
		return nil, err
	}
	defer func() { _ = syscall.Close(rootFD) }()
	candidates, err := scanOutputDirectory(rootFD, "")
	if err != nil {
		return nil, err
	}
	sort.Slice(candidates, func(left, right int) bool { return candidates[left].name < candidates[right].name })
	var total int64
	for _, candidate := range candidates {
		if candidate.size < 0 || candidate.size > limits.MaxFileBytes || candidate.size > limits.MaxTotalBytes-total {
			return nil, ErrQuota
		}
		total += candidate.size
	}

	contents := make([][]byte, len(candidates))
	for index, candidate := range candidates {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		file, err := openOutputFile(rootFD, candidate.name)
		if err != nil {
			return nil, err
		}
		data, readErr := io.ReadAll(io.LimitReader(file, limits.MaxFileBytes+1))
		closeErr := file.Close()
		if readErr != nil {
			return nil, fmt.Errorf("read output %q: %w", candidate.name, readErr)
		}
		if closeErr != nil {
			return nil, fmt.Errorf("close output %q: %w", candidate.name, closeErr)
		}
		if int64(len(data)) != candidate.size {
			return nil, ErrUnsafePath
		}
		contents[index] = data
	}

	references := make([]Reference, 0, len(candidates))
	for index, candidate := range candidates {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		data := contents[index]
		digest := sha256.Sum256(data)
		digestText := hex.EncodeToString(digest[:])
		mediaType := outputMediaType(candidate.name)
		uploaded, err := upload(ctx, mediaType, data)
		if err != nil {
			return nil, fmt.Errorf("upload output %q: %w", candidate.name, err)
		}
		if strings.TrimSpace(uploaded.ArtifactID) == "" || strings.TrimSpace(uploaded.ArtifactID) != uploaded.ArtifactID ||
			!strings.EqualFold(uploaded.SHA256, digestText) || uploaded.SizeBytes != int64(len(data)) || uploaded.MediaType != mediaType {
			return nil, ErrIntegrity
		}
		references = append(references, Reference{
			ArtifactID: uploaded.ArtifactID, SHA256: digestText, SizeBytes: int64(len(data)),
			MediaType: mediaType, Role: "output", Name: filepath.ToSlash(candidate.name),
		})
	}
	return references, nil
}

type outputCandidate struct {
	name string
	size int64
}

func validateLimits(limits Limits) error {
	if limits.MaxFileBytes <= 0 || limits.MaxTotalBytes <= 0 || limits.MaxFileBytes == int64(^uint64(0)>>1) || limits.MaxTotalBytes == int64(^uint64(0)>>1) {
		return errors.New("positive finite artifact quotas are required")
	}
	return nil
}

func validateInput(input Input) error {
	if strings.TrimSpace(input.ArtifactID) == "" || strings.TrimSpace(input.ArtifactID) != input.ArtifactID ||
		input.SizeBytes < 0 || len(input.SHA256) != sha256.Size*2 || strings.ToLower(input.SHA256) != input.SHA256 {
		return ErrIntegrity
	}
	if _, err := hex.DecodeString(input.SHA256); err != nil {
		return ErrIntegrity
	}
	mediaType, _, err := mime.ParseMediaType(input.MediaType)
	if err != nil || mediaType == "" || strings.IndexByte(input.MediaType, 0) >= 0 {
		return ErrIntegrity
	}
	return nil
}

func inputNames(inputs []Input) ([]string, error) {
	counts := make(map[string]int)
	ids := make(map[string]struct{}, len(inputs))
	baseNames := make([]string, len(inputs))
	for index, input := range inputs {
		if _, exists := ids[input.ArtifactID]; exists {
			return nil, ErrIntegrity
		}
		ids[input.ArtifactID] = struct{}{}
		name := sanitizeFilename(input.Name)
		baseNames[index] = name
		counts[strings.ToLower(name)]++
	}
	used := make(map[string]struct{}, len(inputs))
	result := make([]string, len(inputs))
	for index, input := range inputs {
		name := baseNames[index]
		if counts[strings.ToLower(name)] > 1 {
			name = safeComponent(input.ArtifactID) + "_" + name
		}
		candidate := name
		for suffix := 2; ; suffix++ {
			key := strings.ToLower(candidate)
			if _, exists := used[key]; !exists {
				used[key] = struct{}{}
				result[index] = candidate
				break
			}
			candidate = fmt.Sprintf("%s_%d", name, suffix)
		}
	}
	return result, nil
}

func sanitizeFilename(value string) string {
	value = strings.TrimSpace(strings.ReplaceAll(value, "\\", "/"))
	name := filepath.Base(value)
	if name == "." || name == string(filepath.Separator) || name == ".." {
		name = "artifact"
	}
	var builder strings.Builder
	for _, character := range name {
		if unicode.IsLetter(character) || unicode.IsDigit(character) || strings.ContainsRune("._- ", character) {
			if builder.Len()+len(string(character)) > 180 {
				break
			}
			builder.WriteRune(character)
		} else {
			builder.WriteByte('_')
		}
	}
	name = strings.Trim(builder.String(), ". ")
	if name == "" || name == ".." {
		return "artifact"
	}
	return name
}

func safeComponent(value string) string {
	var builder strings.Builder
	for _, character := range value {
		if character >= 'a' && character <= 'z' || character >= 'A' && character <= 'Z' || character >= '0' && character <= '9' || character == '-' || character == '_' {
			builder.WriteRune(character)
		} else {
			builder.WriteByte('_')
		}
		if builder.Len() >= 80 {
			break
		}
	}
	if builder.Len() == 0 {
		return "artifact"
	}
	return builder.String()
}

func writeVerifiedInput(ctx context.Context, directory, name string, input Input, maxBytes int64, source io.Reader) (ManifestEntry, error) {
	temporary, err := os.CreateTemp(directory, ".input-*")
	if err != nil {
		return ManifestEntry{}, fmt.Errorf("create staged artifact: %w", err)
	}
	temporaryPath := temporary.Name()
	defer func() { _ = os.Remove(temporaryPath) }()
	if err := temporary.Chmod(0o600); err != nil {
		_ = temporary.Close()
		return ManifestEntry{}, err
	}
	digest := sha256.New()
	limit := maxBytes + 1
	written, copyErr := io.Copy(io.MultiWriter(temporary, digest), contextReader{ctx: ctx, reader: io.LimitReader(source, limit)})
	if copyErr != nil {
		_ = temporary.Close()
		return ManifestEntry{}, fmt.Errorf("write staged artifact: %w", copyErr)
	}
	if written > maxBytes {
		_ = temporary.Close()
		return ManifestEntry{}, ErrQuota
	}
	if written != input.SizeBytes || hex.EncodeToString(digest.Sum(nil)) != input.SHA256 {
		_ = temporary.Close()
		return ManifestEntry{}, ErrIntegrity
	}
	if err := temporary.Sync(); err != nil {
		_ = temporary.Close()
		return ManifestEntry{}, err
	}
	if err := temporary.Chmod(0o444); err != nil {
		_ = temporary.Close()
		return ManifestEntry{}, err
	}
	if err := temporary.Close(); err != nil {
		return ManifestEntry{}, err
	}
	if err := os.Rename(temporaryPath, filepath.Join(directory, name)); err != nil {
		return ManifestEntry{}, fmt.Errorf("publish staged artifact: %w", err)
	}
	return ManifestEntry{ArtifactID: input.ArtifactID, SHA256: input.SHA256, SizeBytes: written, MediaType: input.MediaType, Name: name}, nil
}

type contextReader struct {
	ctx    context.Context
	reader io.Reader
}

func (reader contextReader) Read(buffer []byte) (int, error) {
	if err := reader.ctx.Err(); err != nil {
		return 0, err
	}
	return reader.reader.Read(buffer)
}

func writeManifest(path string, manifest Manifest) error {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	encoder := json.NewEncoder(file)
	encoder.SetIndent("", "  ")
	encodeErr := encoder.Encode(manifest)
	if encodeErr == nil {
		encodeErr = file.Sync()
	}
	if encodeErr == nil {
		encodeErr = file.Chmod(0o444)
	}
	closeErr := file.Close()
	if encodeErr != nil {
		return encodeErr
	}
	return closeErr
}

func ensureLoomDirectory(workspace string) (string, error) {
	if strings.TrimSpace(workspace) == "" {
		return "", errors.New("workspace path is required")
	}
	absolute, err := filepath.Abs(workspace)
	if err != nil {
		return "", fmt.Errorf("resolve workspace path: %w", err)
	}
	info, err := os.Lstat(absolute)
	if err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return "", ErrUnsafePath
	}
	loomDir := filepath.Join(absolute, ".loom")
	info, err = os.Lstat(loomDir)
	if errors.Is(err, os.ErrNotExist) {
		if err := os.Mkdir(loomDir, 0o700); err != nil {
			return "", fmt.Errorf("create Loom workspace directory: %w", err)
		}
		return loomDir, nil
	}
	if err != nil {
		return "", fmt.Errorf("inspect Loom workspace directory: %w", err)
	}
	if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return "", ErrUnsafePath
	}
	return loomDir, nil
}

func openOutputsDirectory(workspace string) (int, bool, error) {
	if strings.TrimSpace(workspace) == "" {
		return -1, false, errors.New("workspace path is required")
	}
	absolute, err := filepath.Abs(workspace)
	if err != nil {
		return -1, false, fmt.Errorf("resolve workspace path: %w", err)
	}
	rootFD, err := syscall.Open(absolute, syscall.O_RDONLY|syscall.O_DIRECTORY|syscall.O_CLOEXEC|syscall.O_NOFOLLOW, 0)
	if err != nil {
		if errors.Is(err, syscall.ELOOP) {
			return -1, false, ErrSymlink
		}
		return -1, false, fmt.Errorf("open workspace directory: %w", err)
	}
	loomFD, exists, err := openChildDirectory(rootFD, ".loom")
	_ = syscall.Close(rootFD)
	if err != nil || !exists {
		return -1, false, err
	}
	outputsFD, exists, err := openChildDirectory(loomFD, "outputs")
	_ = syscall.Close(loomFD)
	if err != nil || !exists {
		return -1, false, err
	}
	return outputsFD, true, nil
}

func openChildDirectory(parentFD int, name string) (int, bool, error) {
	fd, err := syscall.Openat(parentFD, name, syscall.O_RDONLY|syscall.O_CLOEXEC|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err == nil {
		var stat syscall.Stat_t
		statErr := syscall.Fstat(fd, &stat)
		if statErr != nil {
			_ = syscall.Close(fd)
			return -1, false, statErr
		}
		if stat.Mode&syscall.S_IFMT == syscall.S_IFDIR {
			return fd, true, nil
		}
		_ = syscall.Close(fd)
		return -1, false, ErrUnsafePath
	}
	if errors.Is(err, syscall.ENOENT) {
		return -1, false, nil
	}
	if errors.Is(err, syscall.ELOOP) {
		return -1, false, ErrSymlink
	}
	return -1, false, fmt.Errorf("open artifact directory %q: %w", name, ErrUnsafePath)
}

func scanOutputDirectory(directoryFD int, prefix string) ([]outputCandidate, error) {
	readFD, err := syscall.Dup(directoryFD)
	if err != nil {
		return nil, err
	}
	directory := os.NewFile(uintptr(readFD), "loom-output-dir")
	entries, err := directory.ReadDir(-1)
	closeErr := directory.Close()
	if err != nil {
		return nil, err
	}
	if closeErr != nil {
		return nil, closeErr
	}
	var candidates []outputCandidate
	for _, entry := range entries {
		name := entry.Name()
		relative := name
		if prefix != "" {
			relative = filepath.Join(prefix, name)
		}
		dirFD, dirErr := syscall.Openat(directoryFD, name, syscall.O_RDONLY|syscall.O_DIRECTORY|syscall.O_CLOEXEC|syscall.O_NOFOLLOW, 0)
		if dirErr == nil {
			nested, scanErr := scanOutputDirectory(dirFD, relative)
			closeErr := syscall.Close(dirFD)
			if scanErr != nil {
				return nil, scanErr
			}
			if closeErr != nil {
				return nil, closeErr
			}
			candidates = append(candidates, nested...)
			continue
		}
		if errors.Is(dirErr, syscall.ELOOP) {
			return nil, fmt.Errorf("output %q: %w", relative, ErrSymlink)
		}
		if !errors.Is(dirErr, syscall.ENOTDIR) {
			return nil, fmt.Errorf("inspect output %q: %w", relative, dirErr)
		}
		fileFD, fileErr := syscall.Openat(directoryFD, name, syscall.O_RDONLY|syscall.O_CLOEXEC|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
		if errors.Is(fileErr, syscall.ELOOP) {
			return nil, fmt.Errorf("output %q: %w", relative, ErrSymlink)
		}
		if fileErr != nil {
			return nil, fmt.Errorf("open output %q: %w", relative, fileErr)
		}
		var stat syscall.Stat_t
		statErr := syscall.Fstat(fileFD, &stat)
		closeErr := syscall.Close(fileFD)
		if statErr != nil {
			return nil, statErr
		}
		if closeErr != nil {
			return nil, closeErr
		}
		if stat.Mode&syscall.S_IFMT != syscall.S_IFREG {
			return nil, fmt.Errorf("output %q: %w", relative, ErrUnsafePath)
		}
		candidates = append(candidates, outputCandidate{name: relative, size: stat.Size})
	}
	return candidates, nil
}

func openOutputFile(rootFD int, relative string) (*os.File, error) {
	parts := strings.Split(filepath.ToSlash(relative), "/")
	if len(parts) == 0 {
		return nil, ErrUnsafePath
	}
	currentFD, err := syscall.Dup(rootFD)
	if err != nil {
		return nil, err
	}
	for _, part := range parts[:len(parts)-1] {
		if part == "" || part == "." || part == ".." {
			_ = syscall.Close(currentFD)
			return nil, ErrUnsafePath
		}
		nextFD, openErr := syscall.Openat(currentFD, part, syscall.O_RDONLY|syscall.O_DIRECTORY|syscall.O_CLOEXEC|syscall.O_NOFOLLOW, 0)
		_ = syscall.Close(currentFD)
		if openErr != nil {
			if errors.Is(openErr, syscall.ELOOP) {
				return nil, ErrSymlink
			}
			return nil, ErrUnsafePath
		}
		currentFD = nextFD
	}
	base := parts[len(parts)-1]
	if base == "" || base == "." || base == ".." {
		_ = syscall.Close(currentFD)
		return nil, ErrUnsafePath
	}
	fileFD, err := syscall.Openat(currentFD, base, syscall.O_RDONLY|syscall.O_CLOEXEC|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	_ = syscall.Close(currentFD)
	if err != nil {
		if errors.Is(err, syscall.ELOOP) {
			return nil, ErrSymlink
		}
		return nil, fmt.Errorf("open output file: %w", ErrUnsafePath)
	}
	var stat syscall.Stat_t
	if err := syscall.Fstat(fileFD, &stat); err != nil {
		_ = syscall.Close(fileFD)
		return nil, err
	}
	if stat.Mode&syscall.S_IFMT != syscall.S_IFREG {
		_ = syscall.Close(fileFD)
		return nil, ErrUnsafePath
	}
	return os.NewFile(uintptr(fileFD), base), nil
}

func outputMediaType(name string) string {
	mediaType := mime.TypeByExtension(filepath.Ext(name))
	if mediaType == "" {
		return "application/octet-stream"
	}
	return mediaType
}
