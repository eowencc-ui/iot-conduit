package version

// Build metadata populated via -ldflags during release compilation.
var (
	Version   = "v2.2.1"
	GitCommit = "dev"
	BuildTime = ""
)

// Info returns a snapshot map of release version metadata.
func Info() map[string]string {
	return map[string]string{
		"version":    Version,
		"git_commit": GitCommit,
		"build_time": BuildTime,
	}
}
