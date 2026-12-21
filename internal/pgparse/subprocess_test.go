package pgparse

import (
	"fmt"
	"os"
	"os/exec"
	"strings"
	"testing"
)

// These tests run each statement in a child process (the test binary
// re-executed with subprocessCaseEnv set) and check the process as a whole:
// the child must exit with status 0 and print one result line carrying the
// expected SQLSTATE.

const (
	subprocessCaseEnv  = "PGPARSE_SUBPROCESS_CASE"
	subprocessSentinel = "PGPARSE-SUBPROCESS-RESULT"
)

type subprocessCase struct {
	sql      string
	wantCode string // SQLSTATE the round trip must end with
}

func subprocessCases() map[string]subprocessCase {
	cases := map[string]subprocessCase{}
	for name, sql := range nestedStatements() {
		cases["nested/"+name] = subprocessCase{sql: sql, wantCode: "54001"}
	}
	for name, sql := range emptyValueStatements() {
		cases["empty/"+name] = subprocessCase{sql: sql, wantCode: "42601"}
	}
	return cases
}

// TestSubprocessChild is the child half; it does nothing in a normal run.
func TestSubprocessChild(t *testing.T) {
	name := os.Getenv(subprocessCaseEnv)
	if name == "" {
		t.Skip("child process only")
	}
	c, ok := subprocessCases()[name]
	if !ok {
		t.Fatalf("unknown subprocess case %q", name)
	}
	tree, err := Parse(c.sql)
	if err == nil {
		_, err = Deparse(tree)
	}
	code, _ := SQLState(err)
	fmt.Printf("%s case=%s sqlstate=%s err=%v\n", subprocessSentinel, name, code, err)
}

func TestParserRoundTripExitsCleanlyInSubprocess(t *testing.T) {
	if testing.Short() {
		t.Skip("spawns one child process per case")
	}
	for name, c := range subprocessCases() {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			out := runSubprocessChild(t, name)
			want := fmt.Sprintf("%s case=%s sqlstate=%s ", subprocessSentinel, name, c.wantCode)
			if !strings.Contains(out, want) {
				t.Fatalf("child did not report sqlstate %s; output:\n%s", c.wantCode, out)
			}
		})
	}
}

func runSubprocessChild(t *testing.T, name string) string {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^TestSubprocessChild$", "-test.count=1")
	cmd.Env = append(os.Environ(), subprocessCaseEnv+"="+name, "GOTRACEBACK=single")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("child for %q did not exit cleanly (%v); output:\n%s", name, err, tail(string(out)))
	}
	return string(out)
}

func tail(s string) string {
	const max = 4000
	if len(s) > max {
		return "…" + s[len(s)-max:]
	}
	return s
}
