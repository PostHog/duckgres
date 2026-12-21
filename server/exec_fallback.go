package server

import (
	"github.com/posthog/duckgres/transpiler"
)

type execFallbackRunner func(string) (ExecResult, error)

// execCompatibilityFallback retries a failed statement in a converted form
// (ALTER/DROP TABLE on a view). A parser rejection while converting ends the
// retry with that error (handled=true) instead of the original failure.
func (c *clientConn) execCompatibilityFallback(query string, execErr error, exec execFallbackRunner) (ExecResult, bool, error) {
	if isAlterTableNotTableError(execErr) {
		alteredQuery, ok, err := transpiler.ConvertAlterTableToAlterView(query)
		if err != nil {
			return nil, true, err
		}
		if ok {
			result, err := exec(alteredQuery)
			return result, true, err
		}
	}

	if isDropTableOnViewError(execErr) {
		alteredQuery, ok, err := transpiler.ConvertDropTableToDropView(query)
		if err != nil {
			return nil, true, err
		}
		if ok {
			result, err := exec(alteredQuery)
			return result, true, err
		}
	}

	return nil, false, nil
}
