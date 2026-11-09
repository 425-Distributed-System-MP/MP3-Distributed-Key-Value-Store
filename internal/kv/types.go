package kv

type Status int

const (
	OK Status = iota
	NotFound
	Timeout
	Error
)

func (s Status) String() string {
	switch s {
	case OK:
		return "OK"
	case NotFound:
		return "NOT_FOUND"
	case Timeout:
		return "TIMEOUT"
	default:
		return "ERROR"
	}
}
