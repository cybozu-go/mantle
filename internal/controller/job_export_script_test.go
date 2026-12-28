package controller

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeExportRBDScript is a stub of the rbd command. It records the arguments of
// every invocation to ${CMD_LOG} and writes ${FAKE_EXPORT_DATA_FILE} to stdout.
// It creates ${FAKE_EXPORT_READ_FILE} if all the data is read.
const fakeExportRBDScript = `#!/bin/bash
set -eu -o pipefail
echo "rbd $*" >> "${CMD_LOG}"
cat "${FAKE_EXPORT_DATA_FILE}"
touch "${FAKE_EXPORT_READ_FILE}"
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

// interruptingMvScript is a stub of the mv command that kills the script instead
// of doing the second mv.
const interruptingMvScript = `#!/bin/bash
set -eu -o pipefail
echo "mv" >> "${CMD_LOG}.mv"
if [ "$(grep -c mv "${CMD_LOG}.mv")" -eq 2 ]; then
    kill -KILL "${PPID}"
    exit 1
fi
export PATH="${PATH#*:}"
exec mv "$@"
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

	sizesFileName = "export-2.sizes.json"
)

// fakeExportData is larger than the pipe buffer so that the tests catch
// deadlocks between the commands reading the export-diff output.
var fakeExportData = append(bytes.Repeat([]byte("0123456789abcdef"), 64*1024), "xyz"...)

type exportScriptConfig struct {
	fullBackup          bool
	transferCompression string
	exportFails         bool
	// exportFileUnwritable makes the writes to the export file fail in the middle.
	exportFileUnwritable bool
	// rerun runs the script again after its first run fails.
	rerun bool

	// existingFiles are created in the export directory before the script runs.
	existingFiles map[string]string
	// extraStubs replace more commands than rbd and zstd.
	extraStubs map[string]string
}

type exportScriptResult struct {
	calls          []string
	terminationLog string
	// exportDataRead is true if the script read all the export-diff output.
	exportDataRead bool

	// files holds the contents of the files in the export directory.
	// fakeExportData is replaced with fakeExportDataPlaceholder.
	files map[string]string

	err error
}

// runExportScript runs the export Job script for the part 2 with the rbd and
// zstd commands stubbed out.
func runExportScript(t *testing.T, conf exportScriptConfig) exportScriptResult {
	t.Helper()

	stubs := map[string]string{
		"rbd":  fakeExportRBDScript,
		"zstd": fakeExportZstdScript,
	}
	maps.Copy(stubs, conf.extraStubs)
	scriptEnv := newJobScriptEnv(t, stubs)
	exportDir := filepath.Join(scriptEnv.dir, "mantle")
	require.NoError(t, os.MkdirAll(exportDir, 0o755))
	for name, content := range conf.existingFiles {
		require.NoError(t, os.WriteFile(filepath.Join(exportDir, name), []byte(content), 0o644))
	}
	exportDataFile := filepath.Join(scriptEnv.dir, "export-data")
	require.NoError(t, os.WriteFile(exportDataFile, fakeExportData, 0o644))
	exportReadFile := filepath.Join(scriptEnv.dir, "export-read")
	terminationLog := filepath.Join(scriptEnv.dir, "termination-log")

	fromSnapName := "snap1"
	if conf.fullBackup {
		fromSnapName = ""
	}

	script := EmbedJobExportScript
	if conf.exportFileUnwritable {
		// The writes beyond 64 KiB fail with EFBIG because SIGXFSZ is ignored.
		script = "trap '' XFSZ; ulimit -f 64\n" + script
	}

	run := func() error {
		// kubelet creates the termination log before the container starts.
		require.NoError(t, os.WriteFile(terminationLog, nil, 0o644))

		// The timeout turns a deadlock in the script into a test failure.
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, "/bin/bash", "-c", script)
		cmd.Env = append(scriptEnv.env,
			"EXPORT_DIR="+exportDir,
			"TERMINATION_LOG="+terminationLog,
			// The root filesystem of the container may be read-only.
			"TMPDIR="+filepath.Join(scriptEnv.dir, "no-such-dir"),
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
			"FAKE_EXPORT_READ_FILE="+exportReadFile,
			fmt.Sprintf("FAKE_EXPORT_FAILS=%t", conf.exportFails),
			"FAKE_COMPRESSED_PREFIX="+fakeCompressedPrefix,
		)
		// The commands left behind by the script may keep the output pipe open.
		// With WaitDelay, Go closes the pipe instead of waiting for them.
		cmd.WaitDelay = time.Second
		out, err := cmd.CombinedOutput()
		t.Logf("script output:\n%s", out)

		return err
	}
	if conf.rerun {
		require.Error(t, run(), "the first run must fail")
	}
	err := run()

	entries, readErr := os.ReadDir(exportDir)
	require.NoError(t, readErr)
	files := map[string]string{}
	for _, entry := range entries {
		content, readErr := os.ReadFile(filepath.Join(exportDir, entry.Name()))
		require.NoError(t, readErr)
		files[entry.Name()] = string(bytes.ReplaceAll(content, fakeExportData, []byte(fakeExportDataPlaceholder)))
	}
	terminationLogContent, readErr := os.ReadFile(terminationLog)
	require.NoError(t, readErr)

	_, statErr := os.Stat(exportReadFile)

	return exportScriptResult{
		calls:          readLogLines(t, scriptEnv.cmdLog),
		terminationLog: string(terminationLogContent),
		exportDataRead: statErr == nil,
		files:          files,
		err:            err,
	}
}

// newExportedDiffSizes returns the sizes the controller reads from the termination message.
func newExportedDiffSizes(uncompressedSize, size int) exportedDiffSizes {
	return exportedDiffSizes{UncompressedSize: new(int64(uncompressedSize)), Size: new(int64(size))}
}

// TestExportJobScriptSizes checks that the script records the sizes of the
// exported part to the sizes file and the termination log.
func TestExportJobScriptSizes(t *testing.T) {
	tests := []struct {
		name          string
		conf          exportScriptConfig
		wantSizes     exportedDiffSizes
		wantCalls     []string
		wantFiles     map[string]string
		expectFailure bool
	}{
		{
			name:      "no compression",
			wantSizes: newExportedDiffSizes(len(fakeExportData), len(fakeExportData)),
			wantCalls: []string{rbdExportDiff},
			wantFiles: map[string]string{"export-2.bin": fakeExportDataPlaceholder},
		},
		{
			name:      "zstd compression",
			conf:      exportScriptConfig{transferCompression: "zstd"},
			wantSizes: newExportedDiffSizes(len(fakeExportData), len(fakeCompressedPrefix)+len(fakeExportData)),
			wantCalls: []string{rbdExportDiff, zstdCompress},
			wantFiles: map[string]string{"export-2.bin.zst": fakeCompressedPrefix + fakeExportDataPlaceholder},
		},
		{
			name:      "full backup",
			conf:      exportScriptConfig{fullBackup: true},
			wantSizes: newExportedDiffSizes(len(fakeExportData), len(fakeExportData)),
			wantCalls: []string{rbdExportDiffFull},
			wantFiles: map[string]string{"export-2.bin": fakeExportDataPlaceholder},
		},
		{
			name: "temporary files left by an interrupted run",
			conf: exportScriptConfig{existingFiles: map[string]string{
				"tmp.bin":        "partial",
				"tmp.sizes.json": "partial",
			}},
			wantSizes: newExportedDiffSizes(len(fakeExportData), len(fakeExportData)),
			wantCalls: []string{rbdExportDiff},
			wantFiles: map[string]string{"export-2.bin": fakeExportDataPlaceholder},
		},
		{
			name: "already exported",
			conf: exportScriptConfig{existingFiles: map[string]string{
				"export-2.bin": "exported",
				sizesFileName:  `{"uncompressedSize":100,"size":8}` + "\n",
			}},
			wantSizes: newExportedDiffSizes(100, 8),
			wantFiles: map[string]string{"export-2.bin": "exported"},
		},
		{
			name: "already exported with zstd compression",
			conf: exportScriptConfig{
				transferCompression: "zstd",
				existingFiles: map[string]string{
					"export-2.bin.zst": "exported",
					sizesFileName:      `{"uncompressedSize":100,"size":8}` + "\n",
				},
			},
			wantSizes: newExportedDiffSizes(100, 8),
			wantFiles: map[string]string{"export-2.bin.zst": "exported"},
		},
		{
			name: "rerun after an interruption between the two mv commands",
			conf: exportScriptConfig{
				rerun:      true,
				extraStubs: map[string]string{"mv": interruptingMvScript},
			},
			wantSizes: newExportedDiffSizes(len(fakeExportData), len(fakeExportData)),
			wantCalls: []string{rbdExportDiff, rbdExportDiff},
			wantFiles: map[string]string{"export-2.bin": fakeExportDataPlaceholder},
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
		{
			name:          "writing the export file fails",
			conf:          exportScriptConfig{exportFileUnwritable: true},
			wantCalls:     []string{rbdExportDiff},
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
				assert.Empty(t, res.terminationLog, "termination log")
				// The temporary files may remain, but the next run must not take
				// the part as exported.
				for name := range res.files {
					assert.NotRegexp(t, `^export-`, name, "files in the export directory")
				}
				if tt.conf.exportFileUnwritable {
					assert.False(t, res.exportDataRead, "the script read all the export-diff output")
				}

				return
			}

			files := maps.Clone(res.files)
			sizesFile := files[sizesFileName]
			delete(files, sizesFileName)
			assert.Equal(t, tt.wantFiles, files, "files in the export directory")
			// Decode the sizes as the controller does.
			assertSizes := func(content, msg string) {
				var sizes exportedDiffSizes
				require.NoError(t, json.Unmarshal([]byte(content), &sizes), msg)
				assert.Equal(t, tt.wantSizes, sizes, msg)
			}
			assertSizes(sizesFile, "sizes file")
			assertSizes(res.terminationLog, "termination log")
		})
	}
}
