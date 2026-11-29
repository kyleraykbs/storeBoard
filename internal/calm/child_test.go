package calm

import (
	"os"
	"os/exec"
)

func runChild(exe string) (string, error) {
	cmd := exec.Command(exe, "-test.run=^TestReniceEveryThread$", "-test.v")
	cmd.Env = append(os.Environ(), "CALM_CHILD=1")
	out, err := cmd.CombinedOutput()
	return string(out), err
}
