package performance

import (
	"os"
	"os/exec"
	"strings"
	"testing"

	"github.com/datazip-inc/olake/tests/testutils"
)

func TestValidateAllowsDisjointStreams(t *testing.T) {
	cdcStreams := []string{"trips_cdc"}
	th := TestHandler{
		TestConfig:      &testutils.TestConfig{},
		BackfillStreams: GetBackfillStreamsFromCDC(cdcStreams),
		CDCStreams:      cdcStreams,
	}
	th.validate(t)
}

func TestValidateRejectsOverlappingStreams(t *testing.T) {
	const helperEnv = "OLAKE_TEST_VALIDATE_OVERLAPPING_STREAMS"
	if os.Getenv(helperEnv) == "1" {
		cdcStreams := []string{"trips_cdc", "airports"}
		th := TestHandler{
			TestConfig:      &testutils.TestConfig{},
			BackfillStreams: GetBackfillStreamsFromCDC(cdcStreams),
			CDCStreams:      cdcStreams,
		}
		th.validate(t)
		return
	}

	// The helper isolates validate's fatal assertion from the test that expects it.
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestValidateRejectsOverlappingStreams$")
	cmd.Env = append(os.Environ(), helperEnv+"=1")
	output, err := cmd.CombinedOutput()
	if err == nil || !strings.Contains(string(output), `stream "airports" appears in both BackfillStreams and CDCStreams`) {
		t.Fatalf("expected validation to reject the overlapping airports stream, got %v\n%s", err, output)
	}
}
