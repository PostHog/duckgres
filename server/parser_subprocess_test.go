package server

import (
	"fmt"
	"os"
	"os/exec"
	"sort"
	"strings"
	"testing"

	"github.com/posthog/duckgres/server/wire"
)

// These run each rejected statement through the real connection handlers in a
// child process (the test binary re-executed with parserSubprocessCaseEnv set)
// and check the process as a whole: the child must exit with status 0 and
// print one result line carrying the expected SQLSTATE and ReadyForQuery.

const (
	parserSubprocessCaseEnv  = "DUCKGRES_PARSER_SUBPROCESS_CASE"
	parserSubprocessSentinel = "PARSER-SUBPROCESS-RESULT"
)

type parserSubprocessCase struct {
	policy   *QueryAccessPolicy
	frames   [][]byte
	wantCode string
}

func parserSubprocessCases() map[string]parserSubprocessCase {
	cases := map[string]parserSubprocessCase{}
	for name, sql := range deeplyNestedStatements() {
		cases["deep/"+name+"/simple"] = parserSubprocessCase{
			frames:   [][]byte{queryFrame(sql)},
			wantCode: "54001",
		}
		cases["deep/"+name+"/extended"] = parserSubprocessCase{
			frames:   [][]byte{parseFrame("s", sql), bindFrame("p", "s"), executeFrame("p"), pgFrame(wire.MsgSync, nil)},
			wantCode: "54001",
		}
	}
	readOnly := &QueryAccessPolicy{ReadOnly: true, AllowedSchemas: []string{"main"}}
	for name, stmt := range emptyValueStatements() {
		cases["empty/"+name+"/simple"] = parserSubprocessCase{
			frames: [][]byte{queryFrame(tierOneMarker + stmt)}, wantCode: "42601"}
		cases["empty/"+name+"/batch"] = parserSubprocessCase{
			frames: [][]byte{queryFrame("DELETE FROM t WHERE id = 1; " + stmt)}, wantCode: "42601"}
		cases["empty/"+name+"/extended"] = parserSubprocessCase{
			frames: [][]byte{parseFrame("s", tierOneMarker+stmt), pgFrame(wire.MsgSync, nil)}, wantCode: "42601"}
		cases["empty/"+name+"/begin_atomic"] = parserSubprocessCase{
			frames: [][]byte{queryFrame(tierOneMarker +
				"CREATE FUNCTION f() RETURNS int LANGUAGE sql BEGIN ATOMIC SELECT 1; " + stmt + "; END")},
			wantCode: "42601"}
	}
	// Transaction statements pass the read-only project policy.
	cases["empty/prepare_tx/read_only_policy"] = parserSubprocessCase{
		policy: readOnly, frames: [][]byte{queryFrame("PREPARE TRANSACTION ''; SELECT 1")}, wantCode: "42601"}
	cases["empty/prepare_tx/read_only_policy_simple"] = parserSubprocessCase{
		policy: readOnly, frames: [][]byte{queryFrame(tierOneMarker + "PREPARE TRANSACTION ''")}, wantCode: "42601"}
	return cases
}

// TestParserSubprocessChild is the child half; it does nothing in a normal run.
func TestParserSubprocessChild(t *testing.T) {
	name := os.Getenv(parserSubprocessCaseEnv)
	if name == "" {
		t.Skip("child process only")
	}
	c, ok := parserSubprocessCases()[name]
	if !ok {
		t.Fatalf("unknown case %q", name)
	}
	conn, out := newPipelineConn(t, &recordingExecutor{})
	conn.queryAccessPolicy = c.policy
	frames := runPipeline(t, conn, out, c.frames...)
	fmt.Printf("%s case=%s codes=%s frames=%s\n", parserSubprocessSentinel, name,
		strings.Join(errorCodes(t, out.Bytes()), ","), frameTypes(frames))
}

func TestConnectionHandlersExitCleanlyInSubprocess(t *testing.T) {
	if testing.Short() {
		t.Skip("spawns one child process per case")
	}
	cases := parserSubprocessCases()
	names := make([]string, 0, len(cases))
	for name := range cases {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		c := cases[name]
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			cmd := exec.Command(os.Args[0], "-test.run=^TestParserSubprocessChild$", "-test.count=1")
			cmd.Env = append(os.Environ(), parserSubprocessCaseEnv+"="+name, "GOTRACEBACK=single")
			raw, err := cmd.CombinedOutput()
			out := string(raw)
			if err != nil {
				if len(out) > 4000 {
					out = out[:4000] + "…"
				}
				t.Fatalf("child did not exit cleanly (%v); output:\n%s", err, out)
			}
			prefix := fmt.Sprintf("%s case=%s codes=%s", parserSubprocessSentinel, name, c.wantCode)
			if !strings.Contains(out, prefix) {
				t.Fatalf("child did not answer with %s first; output:\n%s", c.wantCode, out)
			}
			if !strings.Contains(out, "frames=") || !strings.HasSuffix(strings.Fields(out[strings.Index(out, prefix):])[3], "Z") {
				t.Fatalf("connection did not return to ReadyForQuery; output:\n%s", out)
			}
		})
	}
}
