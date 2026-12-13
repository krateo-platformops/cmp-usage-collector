package main

import (
	"errors"
	"os"
	"os/exec"
	"regexp"
	"strings"
	"testing"
)

// The index writer is started as a real process (this test binary, re-executed) and must exit
// non-zero, with a message naming the field, when the platform source is enabled with any of its
// group, version, resource, namespace or name empty. The check runs before the API server is
// contacted, so no cluster is needed.

const helperEnv = "HOST_METER_TEST_RUN_MAIN"

func TestMain(m *testing.M) {
	if os.Getenv(helperEnv) == "1" {
		os.Args = []string{"host-meter", "index-writer"}
		main()
		os.Exit(0)
	}
	os.Exit(m.Run())
}

func runWriter(t *testing.T, env map[string]string) (string, int) {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^$")
	cmd.Env = []string{helperEnv + "=1", "HOME=" + t.TempDir(), "KUBECONFIG=" + t.TempDir() + "/none"}
	for k, v := range env {
		cmd.Env = append(cmd.Env, "CMP_USAGE_COLLECTOR_"+k+"="+v)
	}
	out, err := cmd.CombinedOutput()
	var ee *exec.ExitError
	if errors.As(err, &ee) {
		return string(out), ee.ExitCode()
	}
	if err != nil {
		t.Fatal(err)
	}
	return string(out), 0
}

func TestPlatformSourceEnabledIncompleteExitsNonZero(t *testing.T) {
	full := map[string]string{
		"INDEX_WRITER_PLATFORM_ENABLED":          "true",
		"INDEX_WRITER_PLATFORM_SOURCE_GROUP":     "composition.krateo.io",
		"INDEX_WRITER_PLATFORM_SOURCE_VERSION":   "v1",
		"INDEX_WRITER_PLATFORM_SOURCE_RESOURCE":  "installers",
		"INDEX_WRITER_PLATFORM_SOURCE_NAMESPACE": "krateo-system",
		"INDEX_WRITER_PLATFORM_SOURCE_NAME":      "installer",
	}
	// Control: complete configuration passes the check (and then stops at the missing cluster).
	out, code := runWriter(t, full)
	if strings.Contains(out, "invalid platform source configuration") {
		t.Fatalf("a complete configuration was refused: %s", out)
	}
	if code == 0 {
		t.Fatalf("expected the control run to stop without a cluster, exit 0: %s", out)
	}
	for _, f := range []string{"GROUP", "VERSION", "RESOURCE", "NAMESPACE", "NAME"} {
		env := map[string]string{}
		for k, v := range full {
			env[k] = v
		}
		env["INDEX_WRITER_PLATFORM_SOURCE_"+f] = ""
		out, code := runWriter(t, env)
		if code == 0 {
			t.Fatalf("%s empty: exited 0: %s", f, out)
		}
		if !strings.Contains(out, "invalid platform source configuration") || !regexp.MustCompile(`needs [a-z, ]*\b`+strings.ToLower(f)+`\b`).MatchString(out) {
			t.Fatalf("%s empty: exit %d without a clear message: %s", f, code, out)
		}
	}
}
