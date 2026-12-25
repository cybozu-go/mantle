package controller

import (
	"bytes"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeExportRBDScript is a stub of the rbd command. It records the arguments of
// every invocation to ${CMD_LOG} and writes ${FAKE_EXPORT_DATA_FILE} to stdout.
const fakeExportRBDScript = `#!/bin/bash
set -eu -o pipefail
echo "rbd $*" >> "${CMD_LOG}"
cat "${FAKE_EXPORT_DATA_FILE}"
if [ "${FAKE_EXPORT_FAILS}" = "true" ]; then
    echo "rbd: export-diff error" >&2
    exit 2
fi
`

// fakeExportZstdScript is a stub of the zstd command. It prepends
// ${FAKE_COMPRESSED_PREFIX} to its stdin instead of compressing it.
const fakeExportZstdScript = `#!/bin/bash
set -eu -o pipefail
echo "zstd $*" >> "${CMD_LOG}"
printf '%s' "${FAKE_COMPRESSED_PREFIX}"
cat
`

const (
	rbdExportDiff = "rbd export-diff -p pool --read-offset 2048 --read-length 1024 " +
		"--from-snap snap1 --mid-snap-prefix uid image@snap2 -"
	rbdExportDiffFull = "rbd export-diff -p pool --read-offset 2048 --read-length 1024 " +
		"--mid-snap-prefix uid image@snap2 -"
	zstdCompress = "zstd -q -c"

	fakeCompressedPrefix = "compressed:"

	// fakeExportDataPlaceholder replaces fakeExportData in the results to keep
	// the diffs of the failed assertions readable.
	fakeExportDataPlaceholder = "<fakeExportData>"
)

// fakeExportData is larger than the pipe buffer so that the tests catch
// deadlocks between the commands reading the export-diff output.
var fakeExportData = append(bytes.Repeat([]byte("0123456789abcdef"), 64*1024), "xyz"...)

type exportScriptConfig struct {
	fullBackup          bool
	transferCompression string
	exportFails         bool

	// existingFiles are created in the export directory before the script runs.
	existingFiles map[string]string
}

type exportScriptResult struct {
	calls []string

	// files holds the contents of the files in the export directory.
	// fakeExportData is replaced with fakeExportDataPlaceholder.
	files map[string]string

	err error
}

// runExportScript runs the export Job script for the part 2 with the rbd and
// zstd commands stubbed out.
func runExportScript(t *testing.T, conf exportScriptConfig) exportScriptResult {
	t.Helper()

	scriptEnv := newJobScriptEnv(t, map[string]string{
		"rbd":  fakeExportRBDScript,
		"zstd": fakeExportZstdScript,
	})
	exportDir := filepath.Join(scriptEnv.dir, "mantle")
	require.NoError(t, os.MkdirAll(exportDir, 0o755))
	for name, content := range conf.existingFiles {
		require.NoError(t, os.WriteFile(filepath.Join(exportDir, name), []byte(content), 0o644))
	}
	exportDataFile := filepath.Join(scriptEnv.dir, "export-data")
	require.NoError(t, os.WriteFile(exportDataFile, fakeExportData, 0o644))

	fromSnapName := "snap1"
	if conf.fullBackup {
		fromSnapName = ""
	}

	cmd := exec.Command("/bin/bash", "-c", EmbedJobExportScript)
	cmd.Env = append(scriptEnv.env,
		"EXPORT_DIR="+exportDir,
		"SRC_IMAGE_NAME=image",
		"FROM_SNAP_NAME="+fromSnapName,
		"SRC_SNAP_NAME=snap2",
		// Use 2 for PART_NUM because, with 0 or 1, the tests would miss some mistakes in
		// the offset calculation, PART_NUM * TRANSFER_PART_SIZE_IN_BYTES: with 0, the
		// offset is 0 whatever it is multiplied by, and with 1, a missing multiplication
		// gives the same offset.
		"PART_NUM=2",
		"TRANSFER_COMPRESSION="+conf.transferCompression,
		"TRANSFER_PART_SIZE_IN_BYTES=1024",
		"EXPORT_TARGET_MANTLE_BACKUP_UID=uid",
		"FAKE_EXPORT_DATA_FILE="+exportDataFile,
		fmt.Sprintf("FAKE_EXPORT_FAILS=%t", conf.exportFails),
		"FAKE_COMPRESSED_PREFIX="+fakeCompressedPrefix,
	)
	out, err := cmd.CombinedOutput()
	t.Logf("script output:\n%s", out)

	entries, readErr := os.ReadDir(exportDir)
	require.NoError(t, readErr)
	files := map[string]string{}
	for _, entry := range entries {
		content, readErr := os.ReadFile(filepath.Join(exportDir, entry.Name()))
		require.NoError(t, readErr)
		files[entry.Name()] = string(bytes.ReplaceAll(content, fakeExportData, []byte(fakeExportDataPlaceholder)))
	}

	return exportScriptResult{
		calls: readLogLines(t, scriptEnv.cmdLog),
		files: files,
		err:   err,
	}
}

// TestExportJobScript checks that the script exports the part to the export file.
func TestExportJobScript(t *testing.T) {
	tests := []struct {
		name          string
		conf          exportScriptConfig
		wantCalls     []string
		wantFiles     map[string]string
		expectFailure bool
	}{
		{
			name:      "no compression",
			wantCalls: []string{rbdExportDiff},
			wantFiles: map[string]string{"export-2.bin": fakeExportDataPlaceholder},
		},
		{
			name:      "zstd compression",
			conf:      exportScriptConfig{transferCompression: "zstd"},
			wantCalls: []string{rbdExportDiff, zstdCompress},
			wantFiles: map[string]string{"export-2.bin.zst": fakeCompressedPrefix + fakeExportDataPlaceholder},
		},
		{
			name:      "full backup",
			conf:      exportScriptConfig{fullBackup: true},
			wantCalls: []string{rbdExportDiffFull},
			wantFiles: map[string]string{"export-2.bin": fakeExportDataPlaceholder},
		},
		{
			name: "temporary files left by an interrupted run",
			conf: exportScriptConfig{existingFiles: map[string]string{
				"tmp.bin": "partial",
			}},
			wantCalls: []string{rbdExportDiff},
			wantFiles: map[string]string{"export-2.bin": fakeExportDataPlaceholder},
		},
		{
			name: "already exported",
			conf: exportScriptConfig{existingFiles: map[string]string{
				"export-2.bin": "exported",
			}},
			wantFiles: map[string]string{"export-2.bin": "exported"},
		},
		{
			name: "already exported with zstd compression",
			conf: exportScriptConfig{
				transferCompression: "zstd",
				existingFiles:       map[string]string{"export-2.bin.zst": "exported"},
			},
			wantFiles: map[string]string{"export-2.bin.zst": "exported"},
		},
		{
			name:          "export-diff fails",
			conf:          exportScriptConfig{exportFails: true},
			wantCalls:     []string{rbdExportDiff},
			expectFailure: true,
		},
		{
			name:          "export-diff fails with zstd compression",
			conf:          exportScriptConfig{transferCompression: "zstd", exportFails: true},
			wantCalls:     []string{rbdExportDiff, zstdCompress},
			expectFailure: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			res := runExportScript(t, tt.conf)
			if tt.expectFailure {
				require.Error(t, res.err, "the script unexpectedly succeeded")
			} else {
				require.NoError(t, res.err, "the script unexpectedly failed")
			}

			assert.ElementsMatch(t, tt.wantCalls, res.calls, "calls")

			if tt.expectFailure {
				// The temporary files may remain, but the next run must not take
				// the part as exported.
				for name := range res.files {
					assert.NotRegexp(t, `^export-`, name, "files in the export directory")
				}

				return
			}

			assert.Equal(t, tt.wantFiles, res.files, "files in the export directory")
		})
	}
}
