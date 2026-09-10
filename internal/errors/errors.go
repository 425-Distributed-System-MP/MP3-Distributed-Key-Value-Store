package errors

type LogQueryErrorCode int

const (
	InvalidQuery   LogQueryErrorCode = iota
	InvalidFlags   LogQueryErrorCode = iota
	ExecutionError LogQueryErrorCode = iota
)

type LogQueryError struct {
	Code    LogQueryErrorCode
	Message string
}

func (e *LogQueryError) Error() string {
	return e.Message
}
