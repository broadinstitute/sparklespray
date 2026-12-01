package sparklesworker

import (
	"fmt"
	"log"
)

// Build information. These are overridden at build time via
//   -ldflags "-X github.com/broadinstitute/sparklesworker.BuildVersion=..."
// (see cli/sparklespray/commands/prep_image.py). If the binary was built
// without them, they remain "unknown".
var (
	BuildVersion = "unknown" // sparklespray version from pyproject.toml
	BuildTime    = "unknown" // UTC timestamp of the build
)

func BuildInfoString() string {
	return fmt.Sprintf("version=%s build_time=%s", BuildVersion, BuildTime)
}

func LogBuildInfo() {
	log.Printf("sparklesworker build info: %s", BuildInfoString())
}
