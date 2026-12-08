package s3

import (
	"encoding/json"
	"os"
	"sync"

	"github.com/cybertec-postgresql/pg_hardstorage/internal/output"
)

var stderrMu sync.Mutex

func logS3(severity output.Severity, op string, body map[string]any) {
	ev := output.NewEvent(severity, "s3", op).WithBody(body)
	raw, err := json.Marshal(ev)
	if err != nil {
		return
	}
	stderrMu.Lock()
	defer stderrMu.Unlock()
	_, _ = os.Stderr.Write(append(raw, '\n'))
}
