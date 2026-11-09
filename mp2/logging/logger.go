package logging

import (
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"time"

	"MP3-Distributed-Key-Value-Store/mp2/api/pb"
	"MP3-Distributed-Key-Value-Store/mp2/internal/membership"
)

// out writes this node's log lines. Setup points it at LOGS_FILE and the
// terminal; the standard log package, which the MP1 querier uses for its
// traces, keeps writing to the terminal only, so a distributed grep doesnt
// count its own trace lines.
var out = log.New(os.Stderr, "", log.LstdFlags|log.Lmicroseconds)
var keyOut = log.New(os.Stderr, "", 0)

type LogOperation string

const (
	Join        LogOperation = "JOIN"
	Leave       LogOperation = "LEAVE"
	Suspect     LogOperation = "SUSPECT"
	Fail        LogOperation = "FAIL"
	Msg_Drop    LogOperation = "MSG_DROP"
	Gossip      LogOperation = "GOSSIP"
	Incarnation LogOperation = "INCARNATION"
	Error       LogOperation = "ERROR"
	Info        LogOperation = "INFO"
	DropRate    LogOperation = "DROP_RATE"
)

type OperationKind string

const (
	Detected OperationKind = "DETECTED"
	Informed OperationKind = "INFORMED"
	System   OperationKind = "SYSTEM"
)

// Logger is one log line. DETECTED lines use About, INFORMED lines use From
// and About, SYSTEM lines use Text.
type Logger struct {
	Type      OperationKind
	Operation LogOperation
	From      *pb.NodeID
	About     *pb.NodeID
	Text      string
}

func getNodeId(node *pb.NodeID) string {
	if node == nil {
		return "unknown"
	}
	return string(membership.ToNodeKey(node))
}

// String formats the line without the timestamp, which log adds.
func (l Logger) String() string {
	switch l.Type {
	case Detected:
		return fmt.Sprintf("[%s] - [%s] of %s", l.Type, l.Operation, getNodeId(l.About))
	case Informed:
		return fmt.Sprintf("[%s] - [%s] from %s about %s", l.Type, l.Operation, getNodeId(l.From), getNodeId(l.About))
	case System:
		return fmt.Sprintf("[%s] - [%s] %s", l.Type, l.Operation, l.Text)
	default:
		return ""
	}
}

func (l Logger) Log() {
	out.Printf("%s\n", l.String())
}

// DetectedEvent is a line about something this node observed itself.
func DetectedEvent(op LogOperation, about *pb.NodeID) Logger {
	return Logger{Type: Detected, Operation: op, About: about}
}

// InformedEvent is a line about something another node told this node.
func InformedEvent(op LogOperation, from, about *pb.NodeID) Logger {
	return Logger{Type: Informed, Operation: op, From: from, About: about}
}

// SystemEvent is a free-text line that is not about a membership change.
func SystemEvent(op LogOperation, format string, args ...any) Logger {
	return Logger{Type: System, Operation: op, Text: fmt.Sprintf(format, args...)}
}

// LogSystem logs a SYSTEM line.
func LogSystem(op LogOperation, format string, args ...any) {
	SystemEvent(op, format, args...).Log()
}

// Fatal logs a SYSTEM ERROR line and exits.
func Fatal(format string, args ...any) {
	LogSystem(Error, format, args...)
	os.Exit(1)
}

// Setup sends log output to both stderr and the file at path, creating the
// file and its directory if needed.
func Setup(path string) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return fmt.Errorf("failed to create log directory for %q: %w", path, err)
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return fmt.Errorf("failed to open log file %q: %w", path, err)
	}
	out.SetOutput(io.MultiWriter(os.Stderr, f))
	keyOut.SetOutput(io.MultiWriter(os.Stderr, f))
	return nil
}

// LogKeyOperation follows MP3's replica trace format and shares the file read
// by MP1 grep. A separate logger avoids membership's timestamp/prefix format.
func LogKeyOperation(event, operation, key string) {
	keyOut.Printf("%s: %s%s %s", time.Now().Format("2006-01-02 15:04:05.000000"), event, operation, key)
}
