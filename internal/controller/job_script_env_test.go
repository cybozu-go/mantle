package controller

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

// jobScriptEnv is an environment to run a Job script with some commands stubbed out.
type jobScriptEnv struct {
	// dir is the directory for the files of the test.
	dir string
	// cmdLog is the file to which the stubs record their arguments.
	cmdLog string
	// env holds the environment variables the scripts have in common.
	env []string
}

// newJobScriptEnv prepares an environment in which stubs, a map from a command name
// to its script, replace the commands.
func newJobScriptEnv(t *testing.T, stubs map[string]string) jobScriptEnv {
	t.Helper()

	// The directory name contains a space so that the tests catch unquoted
	// uses of the paths in the script.
	dir := filepath.Join(t.TempDir(), "dir with space")
	binDir := filepath.Join(dir, "bin")
	require.NoError(t, os.MkdirAll(binDir, 0o755))
	for name, content := range stubs {
		require.NoError(t, os.WriteFile(filepath.Join(binDir, name), []byte(content), 0o755))
	}

	monConfig := filepath.Join(dir, "mon-endpoints")
	require.NoError(t, os.WriteFile(monConfig, []byte("a=192.168.0.1:3300,b=192.168.0.2:3300,c=192.168.0.3:3300"), 0o644))
	cmdLog := filepath.Join(dir, "cmd.log")
	require.NoError(t, os.WriteFile(cmdLog, nil, 0o644))

	return jobScriptEnv{
		dir:    dir,
		cmdLog: cmdLog,
		env: append(os.Environ(),
			"PATH="+binDir+string(os.PathListSeparator)+os.Getenv("PATH"),
			"CEPH_CONFIG="+filepath.Join(dir, "ceph.conf"),
			"MON_CONFIG="+monConfig,
			"KEYRING_FILE="+filepath.Join(dir, "keyring"),
			"ROOK_CEPH_USERNAME=client.admin",
			"ROOK_CEPH_SECRET=dummy-secret",
			"POOL_NAME=pool",
			"CMD_LOG="+cmdLog,
		),
	}
}
